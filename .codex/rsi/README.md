# Codex development feedback

This directory supports Codex development sessions. It has no connection to the API,
broker or production decider. The [workflow](workflow.md) describes the experiment
and review steps. Codex follows those instructions on coding tasks. No background
process, database of chat transcripts or hook approval is required.

## Setup

Use Python 3.11 or newer and Git. After reviewing this directory, install `rsi.py`
and `workflow.md` in `~/.codex/rsi/` and the read-only `harness-reviewer.toml` in
`~/.codex/agents/`. Add the following instruction to the user-owned section of
`~/.codex/AGENTS.md` before any generated block.

> For substantial coding work and before delegation, the parent must read
> `~/.codex/rsi/workflow.md` and run `python3 ~/.codex/rsi/rsi.py recall` in the
> target project. Follow the bounded improvement loop there. Children report evidence
> to the parent. Skip simple answers and diagnostics that prohibit tools.

Check for existing files before replacing anything. Keep a private backup. Start a fresh
session for newly registered roles and global instructions. To uninstall, restore the
previous instruction file and remove only the installed copies, keeping local history.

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

The original `trial` and `judgment` tables are unchanged. The first write adds the
`trial_scope` and `outcome` tables. Use the current CLI for all sessions before
writing private lessons. Older tools cannot enforce these visibility rules. This
is logical filtering inside one local account. Keep all text sanitized, including
labels. The tool never executes recommendations or changes source or settings.

Run `python3 -m unittest discover -s .codex/rsi -v` at the repository root. For a live
smoke check request one short, tool-free reply per named role and verify each actual
child response. A reply confirms dispatch only. Task quality requires separate checks.
