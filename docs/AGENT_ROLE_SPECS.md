# Agent role specifications

The nine analytical contracts live in `runtime_contracts/codex/v1/<agent>/AGENTS.md`.
The Codex CLI loads them from the reviewed release. Each verified decider result
records the canonical SHA-256 alongside its profile evidence.

| Agent | Role | Authority |
| --- | --- | --- |
| `eod-summarizer` | Data-readiness analyst | Reports input quality; no trade view |
| `technical-summarizer` | Technical analyst | Trend/momentum/levels/invalidation; no decision |
| `fundamental-summarizer` | Fundamental and credit analyst | Quality/risk filter; no timing, no decision |
| `signal-decider` | Final reviewer, swing/longer lane | Veto-only (preserve or make safer) |
| `short-term-decider` | Final reviewer, 2–3 session lane | Veto-only (preserve or make safer) |

## What changed in this revision

- **Summarizers are now version-controlled.** Their live workspace `AGENTS.md` files were short, unversioned
  runtime contracts with no provenance check (Core only hashes the deciders). Each is now a canonical file in
  this repository, keeps the old input-boundary and output rules, and adds identity (overriding the persona files
  that sit beside it in the workspace), an ordered method, Korean-market specifics, calibration bands, a
  playbook section and a `details.house_view` structure.
- **Playbooks from external research** (stage analysis and trend template, breakout volume rule, probability-weighted
  scenarios, liquidity impact, earnings preview/recap, invert-first, circle of competence, data-consistency checks,
  pre-trade discipline checklist) are inlined into the contracts because these agents have no tools or skills.
  Each playbook applies only when the request supplies the fields it needs.
- **Deciders gained a "Professional standard" section** placed before `## Output contract`. It is add-only:
  every existing safety sentence is unchanged and the section states it never widens authority.
- Summarizer `risk_flags` use a fixed code vocabulary (`code: 한국어 설명`) so flags can be counted and
  evaluated by the signal lab instead of being free text.

## Design sources

- Role decomposition, bull/bear steelman, pre-mortem and structured-output ideas: TauricResearch/TradingAgents
  (Apache-2.0), adapted, not copied.
- Calibration bands and the "use the whole range" rule address the measured clustering of agent confidence
  (most results near 0.65–0.75) found while evaluating the stored feedback.
- Not-applicable handling of after-close microstructure follows the project's own finding that spread/depth
  were reported as blockers when the market was closed.
- Korean-market specifics (±30% price limit, VI, call auctions, consolidated vs separate statements,
  administrative-issue designations) come from exchange rules and DART conventions.
- Round-trip cost of about 0.5% is the assumption used by `docs/SIGNAL_EVALUATION_LAB.md`.

## Deploying

Deploy the complete Codex directory with Core. The five KRX roles also read their
profile, memory and skill files. The three supplementary analysts and the separate
weekly learning runner read their own versioned contracts directly.
Only legacy gateway installations use `scripts/sync_openclaw_runtime_contract.py`
to export a copy. See the [deployment checks](../RUNBOOK.md).

## Not verified

- Output quality of the new specs has not been exercised against a live model (Codex quota exhausted when
  written). Tests check structure and preserved safety text only.
- Whether the request schemas accept `details.house_view` in every stage must be confirmed per stage; the
  contracts only use it "when the request schema allows free-form `details`".
- Value of the additions is unproven until the signal lab compares pre/post-change agent feedback.
