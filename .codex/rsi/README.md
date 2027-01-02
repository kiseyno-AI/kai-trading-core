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

The tool stores trials and append-only judgments under
`$CODEX_HOME/rsi/state/history.sqlite3` (default `~/.codex`). Keep this directory
outside Git. It uses a digest of the common Git directory to share lessons across
linked worktrees. Separate clones and non-Git working directories have separate histories.
Thread identifiers are hashed for local attribution. This is logical filtering within one
user account, not a security boundary. Use only sanitized summaries.

`recall` checks user, project and role model pins against the local catalog, then returns up to eight
recent outcomes, prioritizing this session. It uses the newest judgment per role and
issue. Pending trials are excluded. `history ROLE ISSUE` includes up to 20 events
and pending trials. The parent supplies verification evidence and reverts failed edits.
The tool never executes recommendations or changes source, model, trust or account settings.

Run `python3 -m unittest discover -s .codex/rsi -v` at the repository root. For a live
smoke check request one short, tool-free reply per named role and verify each actual
child response. A reply confirms dispatch only. Task quality requires separate checks.
