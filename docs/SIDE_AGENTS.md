# Side agents (market context, news events, postmortem)

Three analysts run independently of the per-symbol decision pipeline. They write advisory files.
Their results cannot authorize orders or change a decider's contract.

| Agent | When (KST) | Inputs (all computed in code) | Output |
| --- | --- | --- | --- |
| `market-context-analyst` | trading day, from 21:30 once that day's bars and risk snapshots exist (catch-up until 06:00) | KIS KOSPI/KOSDAQ index (level, range, advancers/decliners, limit moves, 52-week position), KIS market-level investor flows (foreign, institution, individual, sub-groups), KIS US ETF proxies (SPY, QQQ, SOXX, EWY, TLT, UUP, USO, GLD), Bank of Korea daily rates and USD/KRW, stored Korea Exim FX, stored breadth by market and sector from `daily_market_risk_snapshots` plus five-session history | regime, trend, volatility, rotation, drivers, event risk, posture hint |
| `news-event-analyst` | same gate as the market agent | up to 30 symbols (news-driven and filing-driven interleaved): Naver headlines and snippets, official DART filing titles with an importance rule, 1d/5d price move and 20d volume ratio | per-symbol materiality, event type, direction, evidence grade, reaction check |
| `postmortem-analyst` | trading day, from 16:30 | KRX WAIT observations, confirmed outcomes, stored market, business and news context | role-specific [Daily Review](DAILY_REVIEW.md) and candidate contracts |

The weekly learning runner separately uses `weekly-learning-analyst` for its Korean evidence report. Core validates and publishes the learning artifact before the narrative phase. The [weekly report contract](../runtime_contracts/codex/v1/weekly-learning-analyst/AGENTS.md) belongs to that separate job.

The evening gate checks that at least 500 daily bars and 500 risk snapshots exist for the date; until then the run reports `waiting` without using the attempt budget. KIS requests are sent one at a time, 0.25 s apart (the KIS client has no rate limiter and Core may be calling it too). Each live leg is isolated and carries a status. A failing KIS or BOK call is reported to the agent as an error, never hidden
and never filled in. For a past market date the live legs (index, flows, US proxies) are skipped by design.

## How it runs

`python -m app.side_agents run-due` (from `apps/api`) decides what is due, validates each reply and writes accepted results to
`var/side-agents/<agent>/<unit>.json`. `scripts/install_side_agents_launchd.sh` installs a per-user launchd job
that calls the evening analysts every 30 minutes. `scripts/install_side_agents_launchd.sh --daily-review` installs the independent Daily Review job with the same interval. The schedule logic uses KRX time. The legacy weekly postmortem remains available as a manual command.

- **Idempotent:** a finished unit is never re-run. Interrupted news batches resume.
- The evening agents count failed or rejected attempts against `SIDE_AGENTS_MAX_DAILY_ATTEMPTS` (3 by default) per
  agent and day. Retries are at least 25 minutes apart.
- Invalid JSON, an unknown enum, a wrong date or a missing or extra symbol prevents publication.
  Replies that fail the analyst schema are stored under `rejected/`. Postmortem proposals need a sufficient sample, may only
  target `SOUL.md`/`AGENTS.md` of known agents and have confidence capped at 0.70.
- **No side effects:** nothing is written to the database; the only I/O is read-only DB access for the payloads.

Other commands: `run --agent <name> [--date YYYY-MM-DD] [--dry-run]`, `run-due --dry-run`, `status`.
Settings (env): `SIDE_AGENTS_OUTPUT_DIR`, `SIDE_AGENTS_TIMEOUT_SECONDS`, `SIDE_AGENTS_MAX_DAILY_ATTEMPTS`,
`SIDE_AGENTS_NEWS_MAX_SYMBOLS`, `SIDE_AGENTS_NEWS_BATCH_SIZE`, `SIDE_AGENTS_NEWS_LOOKBACK_HOURS`.

## Provider selection

`KRX_DAILY_CODEX_ENABLED=true` selects the [isolated Codex CLI](CODEX_AGENT_CLI.md) for these three analysts, including manual runs, Daily Review and the legacy postmortem. The launchd wrapper reads `apps/api/.env` on each invocation. The account running the job needs a file-backed Codex login and access to the executable selected by `KRX_CODEX_DECIDER_BINARY`.

Each call requests `openai/gpt-6.3-astra` with `high` reasoning effort and the configured `SIDE_AGENTS_TIMEOUT_SECONDS` budget. It receives only its own repository contract at `runtime_contracts/codex/v1/<agent>/AGENTS.md`, the task instructions and its assigned evidence. Core checks the completed session for the requested model and effort before accepting the reply. Missing or mismatched evidence, a changed contract or a failed CLI turn consumes a failed attempt without switching providers.

With the flag off, the agents use OpenClaw `POST /v1/responses` with model `openclaw/<agent>`. Register them in `~/.openclaw/openclaw.json` and install the canonical contracts with `scripts/sync_openclaw_runtime_contract.py --agent <name> --install`. Both providers use the same completion records and retry budgets.

## Data coverage (checked 2026-11-07)

Covered by APIs the system already uses: index, breadth, limit moves, market flows, US overnight proxies (ETFs, not index
closes), Korean rates and FX, sector rotation, official filings, price reaction. **Not covered:** an economic or earnings
calendar (reported to the agent as `not_available`), full news text (Naver gives headline and snippet only, so news
evidence is capped), US index levels and VIX (ETF proxies stand in), FRED series (no key configured).
The deciders produced no `buy` decisions in the six weeks before this was written, so the postmortem can judge
abstentions only.

## Not done / not verified

- Automated tests use a mock gateway and simulated Codex replies. They do not measure live model quality or quota.
- The postmortem uses a compact built-in outcome calculation (51 bp round trip, next-open entry), not the signal lab, which is a separate unmerged PR.
- The market snapshot cache (`/market/snapshot`) was empty when checked; this package does not depend on it.

## Market observations for the two stock deciders

Core can add `signal_decider_policy.market_analyst` to a new short-term or
signal request. It reads the validated file for that KRX date from
`SIDE_AGENTS_OUTPUT_DIR`. A release with a shared `apps/api/.env` symlink
uses the scheduler checkout's `var/side-agents` for this read by default.
Normal writes keep their existing paths. A file saved before the close, at
or after the frozen summary cutoff, or at or after the next open is ineligible.
The historical `completed_at` field records invocation, so Core also checks
the open file's modification time.

Only categorical values, counts, dates, confidence and provenance are
passed. Both roles consider conflicts within their own holding horizon.
Missing data is neutral. Prompt limits drop optional advice before essential
inputs. Revalidation retains the original advice or absence. No analyst runs
during this lookup.

News classification v2 separates a treasury-share application from a
decision, completion, disposal or cancellation. An application alone does
not establish execution. Storage failures retain retry eligibility. A
returning article gets an append-only classification of the original text.
Closed-day v1 coverage is counted separately from current classification.

Preserve original modification times and the integrity of the scheduler's
private output directory. The invocation stamp alone cannot prove when a
result became available. A copied or touched file can be ineligible, and
backdating restored files makes availability untrustworthy. Restore into an
isolated directory for analysis. When changing the classifier version, review
`HISTORICAL_CLASSIFIERS` explicitly before retiring an earlier contract.
