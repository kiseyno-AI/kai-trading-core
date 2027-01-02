# Codex development feedback

This directory supports Codex development sessions. It has no connection to the API,
broker or production decider. The [workflow](workflow.md) describes the experiment
and review steps. Codex follows those instructions on coding tasks. No background
process, database of chat transcripts or hook approval is required.

## Setup

Use Python 3.11 or newer on macOS or Linux and Git. After reviewing this directory,
install `routing.py`, `current_turn.py`, `rsi.py` and `workflow.md` in
`~/.codex/rsi/` and the read-only `harness-reviewer.toml` in
`~/.codex/agents/`. Add the following instruction to the user-owned section of
`~/.codex/AGENTS.md` before any generated block.

> For substantial coding work and before delegation, the parent must read
> `~/.codex/rsi/workflow.md` and run `python3 ~/.codex/rsi/rsi.py recall` in the
> target project. Follow the bounded improvement loop there. Children report evidence
> to the parent. Skip simple answers and diagnostics that prohibit tools.

Check for existing files before replacing anything. Keep a private backup. Start a fresh
session for newly registered roles and global instructions. To uninstall, restore the
previous instruction file and remove only the installed copies, keeping local history.

## Assignment and measurement

The existing parent workflow drives this feature. `recall` previews a route without
writing. `begin` binds a task to its session and project, and returns an opaque
reference. The parent dispatches native agents. The helper never starts another
Codex process on its own. `verify` runs only the explicit final command after
`--` as an argument vector, forwards its output and status, and records the result.
Use a trusted acceptance check as explained in [workflow.md](workflow.md).
Neither an App completion signal nor a successful agent response proves acceptance.

| Core work | Lead | Independent check |
| --- | --- | --- |
| Modeling and validation | quant-analyst | risk-manager |
| Algorithm analysis | quant-analyst | python-pro |
| Risk analysis | risk-manager | quant-analyst |
| Data | backend-developer or python-pro | quant-analyst |
| API | trading_core_api_specialist or backend-developer | docs-researcher |
| Python | python-pro or backend-developer | Parent |
| Documentation | docs-researcher | Parent |
| General | Parent | As needed |

Only project roles without a pinned model are eligible. Missing roles fall back to
an available peer or the parent. Within each pair of interchangeable leads, switch
to the alternate when both have at least five attributed outcomes in this project,
session and kind and its first-pass rate is at least 20 percentage points higher.
The threshold is a routing heuristic. General parent results, other specialties and
unmeasured work cannot influence the comparison. The session profile reports
completed counts, total corrections, open work and three recent checks for the kind.

## App metadata

The helper opens local `state_5.sqlite` and `thread_history_1.sqlite` read-only for
the current thread. In a project with both inherited Core API and quant roles,
automatic classification uses at most 2,048 characters of the active user turn's
first text part. An explicit `--kind` skips that read. Other projects use explicit
kinds or `general`. Prior prompt contents and command outputs are never queried.
The tool looks for up to 20 completed turns with edits or delegation in this thread
over seven days. The unlinked count can include activity predating installation or
work in another project. It misses unregistered research with neither signal.
Treat the count as a prompt to check coverage. Never infer outcomes from it.

App tables are optional and can change. If unavailable, automatic inference and
gap detection can be incomplete. Explicit labels still work. Known child and
archived threads cannot write. Without App metadata the parent must enforce this
boundary. No hook or trust settings change.

## Storage and verification

Keep `$CODEX_HOME/rsi/state/history.sqlite3` outside Git (default home `~/.codex`).
The tool hashes the common Git directory, `CODEX_THREAD_ID` and task key separately
for local attribution. Linked worktrees share project identity. Separate clones and
non-Git directories have distinct histories. All writes require a thread ID.

- New trials, including `team` trials, are private to the originating project and
  session. `recall ROLE` includes the role and team. `history ROLE ISSUE` shows up to
  20 trials and judgments, including pending trials. Only the source session can
  judge or share a new trial. Legacy trials remain project-wide.
- After a pass, `share ID project --lesson SUMMARY` or `share ID global --lesson SUMMARY`
  publishes only the trial ID, role, issue, scope and a manually sanitized summary to
  other sessions within this project or across projects on this machine. These
  sessions receive the summary in recall without access to the underlying history.
  `share ID session` or a failed recheck withdraws the summary.
- `recall` checks user, project and role model pins against the local catalog. It
  returns up to eight judged results. For a given role and issue, private lessons
  take precedence over project records, then external summaries. Latest judgment
  wins within a scope. Pending trials are excluded.
- The parent records measured task results as described in [workflow.md](workflow.md).
  The `outcome` table stores one row per project, session and task with owning role,
  result, rework count, short check evidence and UTC creation time. Identical retries
  return `duplicate`. Conflicting retries fail without changing the first result.
  Dashboard rates describe recorded samples only. Missing evidence remains unknown.

The original `trial` and `judgment` tables are unchanged. The first write adds
`trial_scope`, `outcome` and `work` as needed. The latter stores the hashed keys,
kind, optional hashed turn, failed gate count and last failed check label. The same
App turn cannot be registered twice across projects. A per-session advisory lock
serializes final checks without locking other sessions. Use the current CLI before
writing private lessons. Older tools cannot enforce these visibility rules. This
is logical filtering inside one local account. Keep all text sanitized, including
labels. The tool never executes recommendations or changes source or settings.

Run `python3 -m unittest discover -s .codex/rsi -v` at the repository root. For a live
smoke check request one short, tool-free reply per named role and verify each actual
child response. A reply confirms dispatch only. Task quality requires separate checks.
