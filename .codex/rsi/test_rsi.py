"""Exercise the same CLI used by the Codex parent, in an isolated home."""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CLI = Path(__file__).with_name("rsi.py")


class ImprovementLoop(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.project = self.home / "core"
        self.project.mkdir()
        self.env = dict(os.environ, CODEX_HOME=str(self.home / "codex"), CODEX_THREAD_ID="one")
        self.env = {k: v for k, v in self.env.items() if not k.startswith("GIT_")}
        self.env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")

    def cli(self, *args, ok=True):
        result = subprocess.run(
            [sys.executable, str(CLI), *map(str, args)],
            check=False,
            cwd=self.project,
            env=self.env,
            text=True,
            capture_output=True,
        )
        if not ok:
            self.assertNotEqual(result.returncode, 0)
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def propose(self, role="quant-analyst", change="inherit model", ok=True):
        result = self.cli(
            "trial",
            role,
            "role-model",
            "--cause",
            "retired pin",
            "--change",
            change,
            "--expect",
            "child replies",
            "--model",
            "parent",
            ok=ok,
        )
        if ok:
            return result["id"]

    def test_unshared_trials_stay_in_one_session_and_project(self):
        trial = self.propose()
        self.cli("judge", trial, "pass", "--observed", "READY", "--check", "role smoke")
        self.assertEqual(self.cli("recall")["use"][0]["scope"], "session")
        self.project = self.home
        self.assertFalse(self.cli("recall")["use"])
        self.project = self.home / "core"
        for thread in ("two", ""):
            self.env["CODEX_THREAD_ID"] = thread
            self.assertFalse(self.cli("recall")["use"])
            self.assertFalse(self.cli("history", "quant-analyst", "role-model"))
            self.cli("judge", trial, "fail", "--observed", "error", "--check", "probe", ok=False)
        self.propose(ok=False)

    def test_failed_recheck_withdraws_a_previously_successful_change(self):
        trial = self.propose()
        self.assertFalse(self.cli("recall", "quant-analyst")["use"])
        self.cli("judge", trial, "pass", "--observed", "READY", "--check", "role smoke")
        memory = self.cli("recall", "quant-analyst")
        self.assertEqual(memory["use"][0]["change"], "inherit model")
        self.cli("judge", trial, "fail", "--observed", "timeout", "--check", "retry")
        memory = self.cli("recall", "quant-analyst")
        self.assertFalse(memory["use"])
        self.assertEqual(memory["avoid"][0]["observed"], "timeout")

    def test_role_experience_follows_linked_worktrees_but_stays_in_the_project(self):
        subprocess.run(["git", "init", "-q"], cwd=self.project, check=True, env=self.env)
        subprocess.run(
            [
                "git",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
                "commit",
                "-qm",
                "fixture",
                "--allow-empty",
            ],
            cwd=self.project,
            check=True,
            env=self.env,
        )
        work = self.home / "linked"
        subprocess.run(
            ["git", "-c", "core.hooksPath=/dev/null", "worktree", "add", "--detach", "-q", str(work)],
            cwd=self.project,
            check=True,
            env=self.env,
        )
        trial = self.propose()
        self.cli("judge", trial, "pass", "--observed", "READY", "--check", "role smoke")
        self.cli("share", trial, "project", "--lesson", "Use the selected model")
        self.env["CODEX_THREAD_ID"] = "two"
        self.project = work
        self.assertEqual(self.cli("recall", "quant-analyst")["use"][0]["id"], trial)
        self.assertFalse(self.cli("recall", "python-pro")["use"])
        self.project = self.home
        self.assertFalse(self.cli("recall")["use"])
        self.cli("judge", trial, "fail", "--observed", "error", "--check", "probe", ok=False)

    def test_only_sanitized_verified_advice_can_travel_across_projects(self):
        trial = self.propose()
        exchange = ("share", trial, "global", "--lesson", "Check model availability")
        self.cli(*exchange, ok=False)
        self.cli("judge", trial, "pass", "--observed", "READY", "--check", "role smoke")
        self.cli(*exchange)
        root = self.project
        self.project = self.home
        self.env["CODEX_THREAD_ID"] = "two"
        self.assertEqual(
            self.cli("recall")["use"],
            [
                {
                    "id": trial,
                    "role": "quant-analyst",
                    "issue": "role-model",
                    "scope": "global",
                    "change": "Check model availability",
                }
            ],
        )
        self.assertFalse(self.cli("history", "quant-analyst", "role-model"))
        self.project = root
        self.cli(*exchange, ok=False)
        self.cli("judge", trial, "fail", "--observed", "timeout", "--check", "repeat", ok=False)
        self.env["CODEX_THREAD_ID"] = "one"
        self.cli("judge", trial, "fail", "--observed", "timeout", "--check", "repeat")
        self.cli(*exchange, ok=False)
        self.env["CODEX_THREAD_ID"] = "two"
        self.assertFalse(self.cli("recall")["use"] or self.cli("recall")["avoid"])

    def test_unsupported_pin_is_flagged_before_launch_and_clears_after_repair(self):
        cache = Path(self.env["CODEX_HOME"]) / "models_cache.json"
        cache.parent.mkdir()
        cache.write_text(json.dumps({"models": [{"slug": "working"}]}))
        roles = self.project / ".codex" / "agents"
        roles.mkdir(parents=True)
        role = roles / "quant.toml"
        role.write_text('name = "quant-analyst"\nmodel = "retired"\n')
        self.assertEqual(
            self.cli("recall")["warnings"], ["quant-analyst: model retired absent from cache"]
        )
        role.write_text('name = "quant-analyst"\n')
        self.assertFalse(self.cli("recall")["warnings"])

    def test_legacy_project_review_retains_prior_failures_and_session_attribution(self):
        trial = self.propose()
        self.cli("judge", trial, "fail", "--observed", "wrong model", "--check", "spawn")
        # Legacy installations had trial and judgment only. A read must not migrate them.
        with sqlite3.connect(Path(self.env["CODEX_HOME"]) / "rsi/state/history.sqlite3") as db:
            db.execute("DROP TABLE IF EXISTS trial_scope")
        self.env["CODEX_THREAD_ID"] = "two"
        self.assertEqual(self.cli("recall")["avoid"][0]["id"], trial)
        self.cli("judge", trial, "pass", "--observed", "READY", "--check", "real reply")
        review = self.cli("history", "quant-analyst", "role-model")
        self.assertEqual([row["result"] for row in review], ["pass", "fail"])
        self.assertNotEqual(review[0]["review_session"], review[1]["review_session"])
        self.assertEqual(review[0]["session"], review[1]["session"])
        self.assertNotIn("review_session", self.cli("recall")["use"][0])
        self.assertFalse(self.cli("recall")["avoid"])
        self.cli("judge", trial, "pass", "--observed", "  ", "--check", "x", ok=False)

    def test_reject_relative_home_before_writing_anything(self):
        self.env["CODEX_HOME"] = ".codex"
        self.propose(ok=False)
        self.assertFalse((self.project / ".codex").exists())

    def test_one_project_wide_lesson_and_pending_replacement(self):
        trial = self.propose("team")
        self.cli("judge", trial, "pass", "--observed", "reply", "--check", "live role")
        self.propose("team", "pending")
        use = self.cli("recall", "risk-manager")["use"]
        self.assertEqual([item["id"] for item in use], [trial])

    def test_does_not_create_private_database_under_git_root(self):
        subprocess.run(["git", "init", "-q"], cwd=self.project, check=True, env=self.env)
        self.env["CODEX_HOME"] = str(self.project / "local-codex")
        self.propose(ok=False)
        self.assertFalse((self.project / "local-codex").exists())

    def test_detects_unsupported_parent_defaults_without_printing_config(self):
        config = self.project / ".codex" / "config.toml"
        config.parent.mkdir()
        home = Path(self.env["CODEX_HOME"])
        home.mkdir()
        (home / "models_cache.json").write_text('{"models":[{"slug":"working"}]}')
        (home / "config.toml").write_text('model = "old"\n')
        config.write_text('model = "retired"\n[tools]\nprivate = "sensitive"\n')
        self.assertCountEqual(
            self.cli("recall")["warnings"],
            [
                "user: model old absent from cache",
                "project: model retired absent from cache",
            ],
        )
        (home / "config.toml").write_text('model = "working"\n')
        config.write_text('model_reasoning_effort = "high"\n')
        self.assertFalse(self.cli("recall")["warnings"])

    def test_task_outcomes_require_evidence_and_count_once_per_session_task(self):
        args = ("outcome", "parent", "task-27", "first_pass", "--rework", "0", "--check", "API gates")
        self.assertEqual(self.cli(*args)["status"], "recorded")
        self.assertEqual(self.cli(*args)["status"], "duplicate")
        self.cli(*args[:-1], "other evidence", ok=False)
        self.cli("outcome", "parent", "task-27", "reworked", "--rework", 1, "--check", "retry", ok=False)
        self.env["CODEX_THREAD_ID"] = "two"
        self.assertEqual(self.cli(*args)["status"], "recorded")
        for task, result, count in (("task-28", "reworked", 2), ("task-29", "unresolved", 0)):
            info = self.cli("outcome", "parent", task, result, "--rework", count, "--check", "API gates")
            self.assertEqual(info["status"], "recorded")
        # The dashboard reads this public contract, which exposes only digests for task and session.
        with sqlite3.connect(Path(self.env["CODEX_HOME"]) / "rsi/state/history.sqlite3") as db:
            self.assertEqual(
                db.execute(
                    "SELECT result, count(*), sum(rework) FROM outcome GROUP BY result ORDER BY result"
                ).fetchall(),
                [("first_pass", 2, 0), ("reworked", 1, 2), ("unresolved", 1, 0)],
            )
            self.assertEqual(
                db.execute(
                    "SELECT count(distinct session), count(distinct task), count(distinct project) FROM outcome"
                ).fetchone(),
                (2, 3, 1),
            )
            self.assertFalse(
                db.execute(
                    "SELECT 1 FROM outcome WHERE task LIKE 'task-%' OR session IN ('one','two')"
                ).fetchone()
            )

    def test_outcome_rejects_missing_or_inconsistent_measurements(self):
        for result, n in (("first_pass", 1), ("reworked", 0), ("unresolved", -1), ("completed", 0)):
            self.cli("outcome", "parent", "run", result, "--rework", n, "--check", "suite", ok=False)
        self.cli("outcome", "parent", "run", "first_pass", "--rework", 0, ok=False)
        self.env.pop("CODEX_THREAD_ID")
        self.cli("outcome", "parent", "run", "first_pass", "--rework", 0, "--check", "suite", ok=False)

    def test_external_advice_cannot_displace_private_failure_or_be_reshared(self):
        trial = self.propose()
        self.cli("judge", trial, "fail", "--observed", "blocked", "--check", "local")
        source = self.project
        self.project = self.home
        advice = self.propose()
        self.cli("judge", advice, "pass", "--observed", "READY", "--check", "other")
        self.cli("share", advice, "global", "--lesson", "Try a valid model")
        self.project = source
        memory = self.cli("recall")
        self.assertFalse(memory["use"])
        self.assertEqual(memory["avoid"][0]["id"], trial)
        self.cli("share", advice, "project", "--lesson", "Send this onward", ok=False)
        self.project = self.home
        self.cli("share", advice, "session")
        self.env["CODEX_THREAD_ID"] = "two"
        self.assertFalse(self.cli("recall")["use"])
