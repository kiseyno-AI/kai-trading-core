"""Exercise the same CLI used by the Codex parent, in an isolated home."""

import json
import os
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
        self.env["CODEX_THREAD_ID"] = "two"
        self.project = work
        self.assertEqual(self.cli("recall", "quant-analyst")["use"][0]["id"], trial)
        self.assertFalse(self.cli("recall", "python-pro")["use"])
        self.project = self.home
        self.assertFalse(self.cli("recall")["use"])
        self.cli("judge", trial, "fail", "--observed", "error", "--check", "probe", ok=False)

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

    def test_review_retains_prior_failures_and_session_attribution(self):
        trial = self.propose()
        self.cli("judge", trial, "fail", "--observed", "wrong model", "--check", "spawn")
        self.env["CODEX_THREAD_ID"] = "two"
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
