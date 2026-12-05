# Role-specific entry-pattern planning

Core includes `signal_decider_policy.entry_pattern_policy` in new final-decider
requests for market dates from **2026-12-04**, following the operator's approval
to use the researched conditions in the 2026-12-07 purchase plans.

The context is active advisory price-planning guidance. Each independent decider
assesses the source condition and its own supported proposed prices, recording
the result in existing reason/evidence fields. It does not change confidence
thresholds, quantities, supplied risk gates, WAIT monitoring, or order authority.
An unavailable optional context is neutral to the existing planning process.

| Role | Signed source candle, `(close/open-1)*100` | Supported trigger-plan price condition |
|---|---|---|
| `short-term-decider` | -1% through +4%, inclusive | `trigger_price <= source_close` |
| `signal-decider` | at least +5% | `(target-W)/(W-stop) >= 2`, with positive risk |

For the signal pattern, `W` is the chase cap for an `at_or_above` plan and the
trigger for `at_or_below`. These are proposed-plan calculations, separate from
Core/Exec's deterministic economics. Ordinary `next_open` plans retain their
existing schema; the pattern does not invent trigger or chase levels. Prices
must be independently supported rather than moved to obtain a pattern match.

The pure builder accepts only finite positive open/close values for the exact
source market date. It preserves the candle's sign and inclusive boundaries.
It reads no provider, database, account, or live quote. The schema carries the
role, activation date, research cutoff, source facts, match status, and price
condition. Both normal and compact prompts preserve the exact context.

The conditions were discovered retrospectively among many tested rules using
original WAIT price plans. Historical returns are neither calibrated expected
returns nor success probabilities. A match creates no score bonus, BUY
conversion, execution allowance, or cross-lane veto.

## Persistence and scoped refresh

The context participates in normal and durable decision-input fingerprints.
Persisted revalidation rebuilds dispatched pattern facts from the same source
date. Legacy requests without the field retain that absence. Updating this
context does not itself force redispatch of completed feedback.

To deliberately apply a new approved planning contract to completed decisions,
inspect the exact source summary run, cutoff, role/symbol scopes, and outstanding
failure first. Request only `signal_decider` and `next_open_execution_plan` with
`force=false`, `bypass_prerequisite_gate=false`, and
`reuse_existing_feedback=false`. The stage binds the completed summary cohort;
completed collection and summaries are not selected for rerun. Keep retry reuse
of pairs completed in the new run. Never broaden this into an entire daily
pipeline replay or use a prerequisite bypass.

Deploy a reviewed remote commit, synchronize both versioned runtime contracts
with `scripts/sync_openclaw_runtime_contract.py` (one `--agent` per invocation),
restart Core, and verify health and the served process source. After the scoped
run, verify new request snapshots contain this policy and that the target plan
references the new authoritative decisions. Inspect plan materialization with
`refresh=false`; the market-open dispatch endpoint is not an inspection tool.
