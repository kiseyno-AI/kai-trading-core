# Observed WAIT learning

Core now analyzes stored monitoring outcomes independently for the signal and
short-term deciders. The weekly report supplies evidence to subsequent decider
requests and evaluates one descriptive score-band hypothesis. It does not change
execution thresholds, accepted prices, quantities, risk policy or orders.

## Schedule and storage

`MONITOR_LEARNING_ENABLED=true` is the default. Core's background runner checks
hourly and starts a named, single-flight worker before market lookups and daily
pipeline early exits. Saturday 09:00 KST selects the just-completed Monday–Friday
week; a later weekday catches up that same completed week. KRX holidays are
excluded using the local exchange calendar, without provider calls. Actual
exchange session closes define the economic cutoffs.

The worker reuses `WaitPriceObservations.history` and strict
`WaitPaperLedger.history(..., include_reconstruction=False)`. It does not rerun
deciders, reconstruct missing paths, refresh quotes, publish the legacy weekly
artifact or invoke an LLM. Existing daily-pipeline entry points, prerequisites
and completion gates are unchanged.

Results use the existing `SIDE_AGENTS_OUTPUT_DIR`, defaulting to
`var/side-agents/monitor-learning/YYYY-MM-DD.json`, where the date is the week
start. A per-week nonblocking file lock prevents concurrent scheduled writers;
the existing atomic store prevents partial JSON. A valid completed artifact is
idempotent across worker restarts. A failed write is retried on a later hourly
check. `completed_no_observations` is a successful empty report, independent of
real-trade counts; it does not establish complete market coverage.

With the normal service environment loaded, manual latest-week catch-up is:

```sh
cd apps/api
python -m app.analytics.monitor_learning
```

This uses the same lock/idempotence as scheduling. Historical analysis is also
available through `build_weekly_report` with explicit week, input adapters and
output store; it is not invoked by GET. A late historical report remains readable
after its advisory expiry and cannot become retrospective decision guidance.

## Outcome and algorithm semantics

- Registrations deduplicate by session and decision ID within each role. A
  symbol selected by both roles remains two independent decisions.
- New monitoring cohorts, carry exits and all exits during the reviewed week
  are separate. Repeated session reads cannot count one exit twice. A watched
  carry with a known ledger is not classified as a missing ledger or a new
  entry in the threshold experiment.
- Closed-subset net returns weight frozen entry capital. They use the ledger's
  recorded net P&L and frozen costs, not a new fee assumption or an arithmetic
  average. Missing quantities, costs, paths and unclosed positions remain
  outside realized performance with visible counts. Account identities,
  quantities, capital and money totals are not included in the artifact.
- Score buckets use the original frozen confidence, with an explicit unknown
  bucket and per-bucket decision/ledger denominators. They are descriptive
  statistics, not calibrated probabilities; the ledger does not establish
  historical model-version provenance.
- The shadow comparison keeps the configured confidence floor as baseline and
  examines one fixed adjacent 0.5-point band, bounded at zero. It does not
  select the best threshold from this week's results. Carry decisions are
  excluded from this new-entry experiment.
- Unresolved or unobserved additional decisions make the result insufficient.
  At least 20 resolved additions across five distinct sessions are required
  even to emit a forward-test hypothesis. These are triage requirements, not
  a significance test, validated probability, portfolio simulation or proof
  of profit. `promotion_allowed` is always false.
- Core-owned recommendations identify evidence repair, score-calibration
  validation or a forward experiment. Negative closed-subset performance
  cannot produce an entry-quality recommendation while other entered
  outcomes are censored or evidence is missing. A complete eligible losing
  cohort may produce a hypothesis for review, never an execution veto.

## Use in both deciders

Valid evidence is attached as
`signal_decider_policy.monitor_learning` before both normal and durable input
generation. The role-specific context carries its week, publication time,
content hash, evidence, bounded recommendations and limitations. Both full and
compressed prompts retain this policy context. Existing `performance_criteria`
remain separate.

Both canonical decider contracts define same-role advisory use, neutral handling
of missing optional evidence and censored-outcome limits. After a reviewed remote
revision is deployed, install and check both live contracts using the existing
`scripts/sync_openclaw_runtime_contract.py` workflow before dispatch. Merely
merging a contract file does not synchronize its OpenClaw workspace copy.

The exact aware source-knowledge cutoff is honored. Without a valid cutoff,
the reader conservatively uses the earlier of now and that market date's KST
end. An artifact published after the cutoff or beyond its advisory window is
excluded. Advisory expiry is fourteen days after the reviewed Friday.
Missing, corrupt, unreadable, expired or future evidence leaves the existing
request intact. Stored JSON passes strict scalar schemas and a content-hash
check before it can be read or supplied to a model.

During dispatch revalidation, optional learning remains frozen request evidence:
Core reloads authoritative policy normally and carries the already-dispatched
learning context forward. A file disappearing or a new report arriving during
an agent call therefore cannot create a spurious policy-generation failure.
New requests load current eligible evidence and include it in both fingerprints.

## Read contract for the web owner

`GET /agent-context/monitor-learning?week_start=2026-11-23&limit=8` reads saved
artifacts under existing bearer authentication. Omitting `week_start` lists up
to eight recent valid reports; `limit` accepts 1–12. The response is
`{"market":"KRX","reports":[...]}`. Empty/unavailable reads return an empty
array. GET performs no analysis, writes, repair, provider or agent calls.

Each role exposes `new_cohort`, `exits_during_week`, `carry_exits`, `coverage`,
`score_buckets`, `shadow_comparison` and `recommendations`. Recommendation codes
have fixed Core meanings; completion status is separate from evidence
sufficiency. See the [endpoint reference](../.codex/skills/fastapi-trading-api/references/api/agent-context-monitor-learning.md).

## Validation and operational limits

Focused tests cover cost-weighted outcomes, role independence, carry dedup,
censoring, late evidence, holidays, zero confidence floors, publication/expiry,
hash/schema failures, restart idempotence, locks, failed-write retry, prompt
transport/fingerprints, revalidation fallback, API auth/validation and off-loop
failure isolation. A stored-only replay reproduced the independent earlier
analysis for registrations, new/carry cohorts and weighted net returns. Full
results and source data remain private outside Git. This validates accounting,
not strategy performance.

The worker reports the most recent completed week; it does not silently replay
every missing historical week. It preserves path gaps rather than inventing
quotes. The legacy external weekly publisher/agent-improvement PR loop is
separate and is not activated or repaired by this module. No automatic contract
editing, PR creation, threshold promotion or production order authority is added.
