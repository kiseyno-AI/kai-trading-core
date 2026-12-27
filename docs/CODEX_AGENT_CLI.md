# Isolated KRX role evaluations

`scripts/kai-agent` runs a single Codex role against stored evidence. The command is independent of FastAPI, scheduled KRX processing, stage recovery, OpenClaw dispatch and order execution. It writes private local observations only. A CLI success cannot complete a daily stage, authorize an order or publish a strategy.

## Operation

Use the Core Python 3.11+ environment, the usual PostgreSQL connection settings for reading completed KRX cohorts, and a local Codex CLI with a file-backed sign-in. The launcher defaults to `apps/api/.venv/bin/python`. Set `KAI_AGENT_PYTHON` to an absolute Core Python path for a standalone release. The agent process uses the standard system, Homebrew and /usr/local binary directories. For a local installation, link the reviewed release’s launcher into a directory on PATH and link its untracked `apps/api/.venv` to the Core environment. The wrapper disables automatic migrations and background jobs. All cohort reads use explicit read-only transactions.

```sh
scripts/kai-agent list
scripts/kai-agent memory signal-decider
scripts/kai-agent status
scripts/kai-agent logs technical-summarizer --date 2026-12-14 --limit 5
scripts/kai-agent run technical-summarizer --date 2026-12-14 --all --dry-run
scripts/kai-agent run technical-summarizer --date 2026-12-14 --symbol 000050 --show
scripts/kai-agent run technical-summarizer --date 2026-12-14 --all --workers 3
scripts/kai-agent run technical-summarizer --date 2026-12-14 --all --cached-only
scripts/kai-agent review weekly-analyst --date 2026-12-07 --report /path/to/weekly.json --show
scripts/kai-agent review data-integrity-auditor --date 2026-12-14 --report /path/to/daily.json --dry-run
```

- Dates are explicit KRX session dates. Weekly reports require the Monday starting the report week. Use a symbol actually present in that role's completion proof.
- `--dry-run` constructs prompts without dispatch or writes. `--cached-only` revalidates prior results against current evidence without dispatch or writes. Both read the original source. Missing or invalid records produce a nonzero exit.
- Ordinary `run` and `review` calls send the selected evidence to Codex and can consume quota. A valid matching result is reused. Select one result with `--show` to print its validated feedback. Keep its contents private.
- The default is one worker. Up to three can finish the current batch together. Credential, quota, process, source and storage failures stop new batches. Three invalid responses also stop dispatch. Correct the cause before resuming. A failed response is never converted into a valid answer.
- Status and logs default to each role's latest local date. Counts include earlier attempts and different profile revisions. `current_profile_ok` counts successes under the installed role instructions and configuration. An active lock represents work in progress. For exact coverage of the current profile use `--cached-only`. Reported token and timing data for a cache hit describe its original call.

## Responsibilities and memory

Each CLI role under [runtime_contracts/codex](../runtime_contracts/codex) has its own role instructions, curated `MEMORY.md`, analysis skill and timeout/effort configuration. Each of the five KRX analysts also loads its own [canonical analytical contract](../runtime_contracts/codex/v1) from the same release. This preserves the detailed confidence, evidence and output rules. Updating any of these inputs changes the profile hash and separates cached comparisons. Edit these versioned files through review. Observations never rewrite memory. A new session loads only its assigned files and projected evidence. Operator chat history, other role memories and stored baseline answers are excluded. A decider can receive explicitly supplied upstream summaries.

| Role | Focus |
| --- | --- |
| eod-summarizer | Session, source quality, comparable prices |
| technical-summarizer | Trend, momentum, participation and invalidation |
| fundamental-summarizer | Reporting periods, DART evidence, valuation and solvency |
| short-term-decider | Tactical planning with a three-session maximum |
| signal-decider | Independent swing thesis, holding window and risk |
| weekly-analyst | Aggregate touch, fill and simulation counts, testable hypotheses |
| data-integrity-auditor | Daily coverage, finding counts and missing proofs |

Each standalone comparison runs `codex exec` in a temporary workspace with a fresh home, a new session, a link to the operator's existing login and read-only sandbox settings. Shell, app, plugin, memory, web and multi-agent features are disabled. The technical summarizer supplies [Codex structured output](https://learn.chatgpt.com/docs/non-interactive-mode) with a temporary JSON schema for nested views and scenarios. The schema participates in the profile hash. Empty lists and nullable fields preserve missing evidence. The runner rejects tool events, incomplete turns and invalid JSON. Core contract checks remain mandatory. The EOD summarizer uses the local CLI default, which can change between runs. Record CLI and model versions separately for controlled benchmarks. No long-lived agent service is required.

## Evidence and reproducibility

The latest relevant stage must be complete with valid scope evidence. A partial day is eligible only when the selected stage and its dependencies are proven and no daily run remains open. The loader checks the day before and after a repeatable read. It verifies symbols, role, run lineage, cutoff and decision snapshot identities. A missing row, duplicate, contradictory same-day evidence or scope mismatch stops the affected evaluation. The two decider cohorts may have different sizes.

Prompts reuse Core's batch preparation and restore bounded score availability, hard blocks and forecast evidence. Technical prompts preserve market-relative evidence. Both deciders also receive available positive numeric prior 20-session highs and lows and 10/20/50-session moving averages when the signal identifies the same symbol and session. The three-session close forecast uses the third step of the existing path. It cannot establish whether the target or stop was touched first. The launcher defaults to a 150,000 character message budget, adjustable with `OPENCLAW_AGENT_MAX_PROMPT_CHARS`. Role instructions are loaded separately. Review commands project only selected aggregate fields. Weekly input needs the sealed weekly opportunity review and six source digests. Daily input requires a completed integrity report, with checks on findings and proof availability. These checks establish structural consistency. They cannot authenticate the producer. Use trusted report files.

Observations live under `~/.local/share/kai-agents/<role>/<date>/`. Successes are keyed by original evidence identity, prompt and role configuration. Private JSON files contain the validated original output, telemetry and integrity metadata. They exclude raw prompts, baseline text and provider diagnostics. Records are published atomically with a per-key lock and checksum. Interrupted or failed work may require a new call. A corrupted success fails closed. Preserve it for investigation. Aggregate run reports live under `~/.local/share/kai-agents/reports/<role>/<date>/`.

Compare identical roles and dates. The comparison uses Core-normalized answers on each side. It reports valid coverage, paired latency, token totals with missing counts, confidence differences, flag counts and action agreement when applicable. A timing delta is the median of individual differences. Cached input is already included in total input. Different prompts, transport, model versions and historical load can affect results. For paired technical summaries, `technical_review` counts structured views, stated invalidations, groups of two to four numeric scenario weights totaling 100%, and explicitly high extension above the contract’s 0.60 confidence cap. These are diagnostic counts. They leave scores and validation status intact. Review factual claims against source values separately. Investment performance requires later outcomes and independent forward validation. See [role evidence](CODEX_ROLE_EVIDENCE.md) for the source material and limits of each analytical check.

## Daily routing

`KRX_DAILY_CODEX_ENABLED=true` selects Codex for all three KRX summarizers and
both independent deciders in scheduled PyKRX runs, explicit stages, targeted
recovery and the pre-open weekly policy rebind. It also selects the three
[supplementary analysts](SIDE_AGENTS.md) in their own jobs. With this flag
off, `KRX_DAILY_TECHNICAL_CODEX_ENABLED` still controls the original
technical-only rollout. Both flags default off.

Full routing also covers DART feedback follow-ups, bounded retries, direct
KRX symbol dispatch (including background requests) and market EOD summaries.
The market request produces a single feedback object per summarizer under
`__MARKET__`. It never enters the symbol batch or decider path. These calls
use the same versioned contracts and require no gateway or workspace sync.
In full Codex mode the legacy subagent experiment returns HTTP 409 before
queueing. Use `POST /agent-context/feedback/dispatch/symbols` for supported
symbol requests. Gateway session cleanup returns `skipped` and retains history.
Keep the separate OpenClaw US equity pipeline disabled on Codex-only hosts.
Score thresholds, trading authority and order
logic are unchanged.

Core dispatches one symbol in a fresh process, with at most three concurrent
calls subject to Core's lower parallelism setting. Each role has an independent
failure counter per parent. Authentication, quota and other terminal
provider errors stop new calls for that role. Three consecutive retryable
failures in completion order also stop new calls. Active calls can finish.

EOD symbol summaries use a strict JSON schema for the evidence ledger, market
context, checks and gap classification. Market-wide summaries retain their own
envelope. A completed EOD turn with an empty, oversized or malformed answer
fails only its symbol and remains subject to the existing parent retry budget.
The normal parent records which symbols it has retried. With the default
three cycles, even if all EOD answers are malformed, each symbol gets one
initial attempt and at most one follow-up in that parent.
These answers do not increment the role stop counter. Invalid CLI event streams,
missing or unreadable output files and response contract violations still count.
For rejected output, inspect `dispatch_diagnostics.output_failure` in the
failure context. Only the failure category is retained, never raw CLI output.

Skipped calls have no provider attempt. Check the recorded cause before
[rollback or targeted recovery](../RUNBOOK.md#daily-krx-agents-with-codex).
A failure never switches providers automatically. An earlier valid publication
remains eligible for reuse under the normal evidence rules.

### Confirming a publication

Inspect `daily_codex_enabled` on the parent and `agent_backend=codex_cli` on
each new child. Technical children retain the `technical_backend` marker.
Check the role, provider and profile SHA-256 in
`summary_payload.decision_provenance.runtime_contract`. CLI comparisons and
the local status command have no daily publication authority.

The EOD summarizer keeps its ephemeral CLI default, low effort and 180-second
limit. Its default-model label carries no identity guarantee. The other roles
below use `openai/gpt-6.3-astra` with completed-session verification through
`KRX_CODEX_DECIDER_BINARY` (service default `codex`).

| Role | Effort | Role timeout in seconds |
| --- | --- | ---: |
| Technical summary | high | 295 |
| Fundamental summary | medium | 295 |
| Short-term and signal decisions | ultra | 295 |
| Weekly review | ultra | 600 |
| Daily integrity audit | medium | 300 |

Daily calls still respect the shorter batch budget. Technical and fundamental
summaries record the verified model and role contract. Only deciders attach
`model_identity` for decision admission.
The standalone launcher prefers the bundled ChatGPT CLI on macOS when no
binary override is present. It reads the caller's environment. Explicit
`OPENCLAW_SIGNAL_DECIDER_EXPECTED_MODEL` and
`OPENCLAW_SHORT_TERM_DECIDER_EXPECTED_MODEL` pins still take priority.
Model and effort are part of the standalone comparison cache key.
Each verified call keeps the
single-session registry and rollout in the private temporary home only until
verification. Core compares the completed turn, model, reasoning effort, provider, usage, thread,
response and final answer with the CLI output, reading committed SQLite WAL
updates. The identity source `codex_cli_completed_session` records local
runtime evidence. The server provides no independent model attestation here.
The daily runtime contract records `reasoning_effort` only after verification.
A missing or incompatible registry, mismatched model or effort, changed profile or
unverified contract prevents publication. Pin a compatible CLI and retest
the registry format after upgrades. The runner removes the temporary home
on return. Never copy session logs into an audit report.

### Scheduled aggregate reviews

The existing weekly and daily integrity schedules invoke the corresponding
`kai-agent review` commands in the operation examples above with the sealed
weekly report or exact daily audit file. Confirm one valid result, matching
role and date, no errors and `advisory_only=true`. A validated cached review
may be reused. Preserve the deterministic report and its follow-up checks if
the advisory call fails. Advisory output cannot trigger policy or order changes.
