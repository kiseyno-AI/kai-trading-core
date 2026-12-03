# Decider advisory price planning

Both deciders construct independent advisory price plans. Requiring an execution
pass before the agent has supplied the prices needed to evaluate that pass is
circular. The planning request explicitly separates its stage from later
Core/Exec checks; it does not grant execution authority or change a threshold.

## Request policy

The shared payload builder attaches a Core-owned
`signal_decider_policy.advisory_planning` object to each role:

```json
{
  "schema_version": "decider_advisory_planning_v1",
  "decision_stage": "advisory_price_plan",
  "authority": "advisory_only",
  "non_spread_round_trip_cost_bps": 50.0,
  "cost_basis": "server_configured_planning_assumption_not_measured_full_cost",
  "unmeasured_costs": ["live_spread", "slippage"],
  "deferred_checks": [
    "core_post_response_revalidation",
    "live_quote_freshness",
    "full_cost_net_edge",
    "account_and_exposure",
    "order_authorization"
  ],
  "missing_deferred_checks_policy": "pending_never_pass_not_a_thesis_veto_or_confidence_penalty",
  "explicit_current_failures_and_hard_blocks_remain_authoritative": true,
  "conditional_price_and_cost_scenarios_only": true,
  "calibrated_expected_edge_claim_allowed": false,
  "execution_authority": false
}
```

The cost value comes from the existing
`SIGNAL_DECIDER_NEXT_OPEN_NON_SPREAD_ROUND_TRIP_COST_BPS` setting, not an upstream
memo or model response. Its default is 50bp; it is a planning allowance, not
measured fees, spread, slippage or expected profit. Missing deferred checks stay
pending. Explicit current failures, mandatory input-quality hard blocks and
identity/freshness requirements still bind. Unknown never becomes PASS.

Agents may compute evidence-supported trigger/chase/target/stop geometry and
conditional cost scenarios before execution validation. A target's price
distance after assumed cost is conditional upside if reached; it is not a
calibrated probability, expected profit or passed executable-edge gate. An
observed session high can inform resistance and chase risk without becoming a
future ceiling. Targets beyond it require horizon-matched evidence and remain
subject to supplied limits.

Absent auxiliary financial/news detail is neutral unless the thesis depends on
it. Genuine stale, failed or conflicting inputs still use Core's authoritative
input-quality assessment. This removes an automatic missing-detail penalty
without suppressing actual quality warnings.

## Integration and boundaries

The scheduled PyKRX follow-up and explicit/recovery stage service both reach the
same retry service, orchestrator and payload builder. No scheduling, admission,
stage outcome or retry logic changes. Full, trimmed and compressed requests
retain the planning policy. Both normal and durable input fingerprints include
it; refreshed authoritative policy uses the same builder, so unchanged planning
inputs do not cause false policy drift, and a changed configured cost is visible.
For a stored legacy request that never carried this policy, revalidation keeps
that absence instead of retroactively adding a new input. Other authoritative
policy changes and model/contract attestation remain checked normally.

The canonical runtime contracts and response suffix describe the same stage.
Existing response identity, model/contract attestation, complete WAIT geometry,
price coherence, confidence floor, reward/risk and Core/Exec validation remain
in force. No order handler or execution setting is changed. A BUY-shaped
advisory response cannot supply its own execution permission.

After a reviewed remote revision is deployed, synchronize and check both live
runtime contracts using `scripts/sync_openclaw_runtime_contract.py`. Deploy the
matching payload/suffix code and both contracts together before new dispatches;
contract attestation intentionally rejects stale workspace copies. Historical
completed decisions are retained rather than rerun to repair tracking metadata.

## Evidence and validation

Recent monitoring was analyzed separately by role, frozen score, original
decision date and model cohort. Independently observed entries were valued at
exact 1/3/5-session closes, with immature outcomes, missing paths and unknown
scores kept separate. These opportunity labels ignore target/stop execution;
they are not realized strategy returns. Observation selection, overlapping
holdings and small samples prevent a causal claim about a new score cutoff.
Private outcomes and source payloads remain outside Git.

The evidence did not support a blanket score reduction or bonus. This change
repairs a reproducible input/contract contradiction, not a measured profit edge.
Validation covers both roles, transport, fingerprints and downstream gates.
Subsequent evaluations must distinguish the new contract hash from earlier
decisions and compare valid plans and eventual cost-adjusted outcomes, rather
than reward BUY count.

Cost-aware planning and horizon-dependent signals are consistent with
[Gârleanu and Pedersen's dynamic trading model](https://www.nber.org/papers/w15205).
[Daniel and Moskowitz](https://kentdaniel.net/papers/published/jfe_16.pdf) show why
momentum behavior depends on market state. Neither paper validates a local
entry rule, the configured 50bp allowance or a lower confidence threshold.
