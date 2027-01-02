"""Run the parent CLI with isolated Codex and Git state."""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

CLI = Path(__file__).with_name("rsi.py")


class Tracking(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "core"
        self.home = Path(tmp.name) / "codex"
        self.root.mkdir()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("GIT_", "CODEX_"))}
        self.env.update(CODEX_HOME=str(self.home), CODEX_THREAD_ID="fixture-parent")
        for role in ("quant-analyst", "risk-manager", "backend-developer", "python-pro"):
            path = self.root / ".codex/agents" / f"{role}.toml"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f'name = "{role}"\n')

    def call(self, *args, code=0):
        result = subprocess.run(
            [sys.executable, str(CLI), *args],
            check=False,
            env=self.env,
            cwd=self.root,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, code, result.stderr)
        return result

    def cli(self, *args):
        return json.loads(self.call(*args).stdout)

    def begin(self, name="test-a", kind="modeling"):
        return self.cli("begin", "--task", name, "--kind", kind)

    def verify(self, exit_code, *options, task="test-a", code=None):
        return self.call(
            "verify",
            task,
            "--check",
            "holdout",
            *options,
            "--",
            sys.executable,
            "-c",
            f"print('private-gate-output'); raise SystemExit({exit_code})",
            code=exit_code if code is None else code,
        )

    def test_gate_failure_and_retry_are_one_measured_task_without_persisting_command(self):
        plan = self.begin()
        self.assertEqual(plan["route"]["primary"], "quant-analyst")
        self.assertEqual(plan["route"]["reviewer"], "risk-manager")
        self.verify(1)
        pending = self.cli("recall")["profile"]
        self.assertEqual(pending["pending"], 1)
        self.assertEqual(pending["open"][0]["last_failed"], "holdout")
        self.verify(0)
        profile = self.cli("recall")["profile"]
        self.assertEqual(profile["pending"], 0)
        stats = profile["kinds"]["modeling"]
        self.assertEqual((stats["total"], stats["first"], stats["rework"]), (1, 0, 1))
        with sqlite3.connect(self.home / "rsi/state/history.sqlite3") as db:
            self.assertEqual(
                db.execute("SELECT role,result,rework,evidence FROM outcome").fetchall(),
                [("parent", "reworked", 1, "holdout passed")],
            )
            text = " ".join(db.iterdump())
            for private in ("fixture-parent", "test-a", "private-gate-output", sys.executable):
                self.assertNotIn(private, text)

    def test_unverified_work_does_not_create_success_or_cross_session_or_project(self):
        self.begin()
        self.begin()
        profile = self.cli("recall")["profile"]
        self.assertEqual(profile["pending"], 1)
        self.assertEqual(profile["kinds"], {})
        self.env["CODEX_THREAD_ID"] = "second"
        self.assertEqual(self.cli("recall")["profile"]["pending"], 0)
        self.assertNotIn("private-gate-output", self.verify(0, code=1).stdout)
        self.env["CODEX_THREAD_ID"] = "fixture-parent"
        self.root = self.root.parent
        self.assertEqual(self.cli("recall")["profile"]["pending"], 0)

    def test_only_attributed_outcomes_change_future_peers_for_this_kind_and_session(self):
        for i in range(5):
            for role, result in (("python-pro", "first_pass"), ("backend-developer", "unresolved")):
                task = f"{role}-{i}"
                self.begin(task, "data")
                self.cli("outcome", role, task, result, "--rework", "0", "--check", "fixture")
        plan = self.begin("next", "data")
        self.assertEqual(plan["route"]["primary"], "python-pro")
        self.assertEqual(plan["route"]["reason"], "verified")
        self.assertEqual(self.begin("model", "modeling")["route"]["primary"], "quant-analyst")
        self.env["CODEX_THREAD_ID"] = "another"
        self.assertEqual(self.begin("next", "data")["route"]["primary"], "backend-developer")

    def test_success_cannot_be_double_counted_or_rerun_accidentally(self):
        self.begin()
        self.verify(0, "--role", "quant-analyst")
        self.assertNotIn("private-gate-output", self.verify(0, code=1).stdout)
        self.assertEqual(self.cli("recall")["profile"]["kinds"]["modeling"]["first"], 1)
        self.call("begin", "--kind", "api", "--task", "test-a", code=1)

    def test_missing_thread_or_ambiguous_task_fails_before_running_a_command(self):
        self.call("begin", code=1)
        self.env.pop("CODEX_THREAD_ID")
        self.call("begin", "--task", "missing", code=1)
        self.assertNotIn("private-gate-output", self.verify(0, code=1).stdout)

    def test_failed_check_can_end_unresolved_without_any_correction(self):
        ref = self.begin()["task"]
        self.verify(1, task=ref)
        args = ["--rework", "0", "--check", "fixed-sample mismatch"]
        self.call("outcome", "parent", ref, "first_pass", *args, code=1)
        self.cli("outcome", "parent", ref, "unresolved", *args)
        profile = self.cli("recall", "--kind", "modeling")["profile"]
        self.assertEqual(profile["kinds"]["modeling"]["unresolved"], 1)
        self.assertEqual(profile["kinds"]["modeling"]["rework"], 0)
        self.assertEqual(profile["recent"][0]["check"], "fixed-sample mismatch")
        self.assertEqual(self.cli("recall", "--kind", "algorithm")["profile"]["recent"], [])
        self.env["CODEX_THREAD_ID"] = "another"
        self.assertEqual(self.cli("recall", "--kind", "modeling")["profile"]["recent"], [])

    def test_infrastructure_and_missing_program_stay_open(self):
        self.begin()
        self.verify(2)
        self.call("verify", "test-a", "--check", "suite", "--", "./missing-exe", code=1)
        profile = self.cli("recall")["profile"]
        self.assertEqual(profile["open"][0]["failed_checks"], 0)
        self.assertFalse(profile["kinds"])

    def app(self):
        self.home.mkdir()
        with sqlite3.connect(self.home / "state_5.sqlite") as db:
            db.executescript("""
                CREATE TABLE threads(id,thread_source,archived);
                INSERT INTO threads VALUES ('fixture-parent','user',0),('child','subagent',0),('old','user',1);
            """)
        with sqlite3.connect(self.home / "thread_history_1.sqlite") as db:
            db.executescript("""
                CREATE TABLE thread_turns(thread_id,turn_id,rollout_ordinal,status,completed_at,first_user_item_id);
                CREATE TABLE thread_items(thread_id,turn_id,item_id,item_type,item_json);
                INSERT INTO thread_turns VALUES ('fixture-parent','raw-id',1,'inProgress',NULL,'x');
                INSERT INTO thread_items VALUES ('fixture-parent','raw-id','x','userMessage',
                    '{"content":[{"text":"알고리즘 분석 private-text"}]}');
                INSERT INTO thread_items VALUES ('fixture-parent','raw-id','y','fileChange',NULL);
            """)

    def test_auto_turn_and_unlinked_metadata_are_private_and_recoverable(self):
        self.app()
        self.assertEqual(self.cli("recall")["kind"], "general")
        (self.root / ".codex/agents/core.toml").write_text('name = "trading_core_api_specialist"')
        self.assertEqual(self.cli("recall")["kind"], "algorithm")
        self.assertFalse((self.home / "rsi").exists())
        plan = self.cli("begin")
        self.assertEqual(plan["route"]["reviewer"], "python-pro")
        self.assertEqual(self.cli("begin")["task"], plan["task"])
        self.assertEqual(self.cli("recall", "--kind", "validation")["kind"], "validation")
        self.call("begin", "--task", "another-name", code=1)
        self.root = self.root.parent
        self.call("begin", "--task", "different-project", code=1)
        self.root = self.root / "core"
        with sqlite3.connect(self.home / "thread_history_1.sqlite") as db:
            db.execute("UPDATE thread_turns SET status='completed',completed_at=?", (int(time.time()),))
            db.execute(
                "INSERT INTO thread_turns VALUES ('fixture-parent','other',2,'completed',?,'z')",
                (int(time.time()),),
            )
            db.execute(
                "INSERT INTO thread_items VALUES ('fixture-parent','other','z','subAgentActivity',NULL)"
            )
        profile = self.cli("recall")["profile"]
        self.assertEqual(profile["unlinked_candidates"], 1)
        self.assertEqual(profile["open"][0]["task"], plan["task"])
        self.verify(0, task=plan["task"])
        with sqlite3.connect(self.home / "rsi/state/history.sqlite3") as db:
            view = str(plan) + str(profile) + " ".join(db.iterdump())
            for private in ("raw-id", "private-text", "fixture-parent"):
                self.assertNotIn(private, view)

    def test_known_children_and_archived_threads_cannot_write_even_with_explicit_label(self):
        self.app()
        for thread in ("child", "old"):
            self.env["CODEX_THREAD_ID"] = thread
            self.call("begin", "--task", "abc", code=1)
            self.call("outcome", "parent", "abc", "first_pass", "--check", "x", "--rework", "0", code=1)
        self.assertFalse((self.home / "rsi").exists())

    def test_active_kind_override_survives_role_recall(self):
        self.app()
        (self.root / ".codex/agents/core.toml").write_text('name = "trading_core_api_specialist"')
        self.cli("begin", "--kind", "python")
        self.assertEqual(self.cli("recall", "python-pro")["kind"], "python")
        self.assertEqual(self.cli("begin")["kind"], "python")

    def test_pinned_role_is_skipped_and_never_receives_default_credit(self):
        (self.root / ".codex/agents/quant-analyst.toml").write_text(
            'name="quant-analyst"\nmodel="retired"'
        )
        self.assertEqual(self.begin()["route"]["primary"], "parent")

    def test_a_second_verification_cannot_run_while_the_first_one_is_active(self):
        self.begin()
        with subprocess.Popen(
            [
                sys.executable,
                str(CLI),
                "verify",
                "test-a",
                "--check",
                "suite",
                "--",
                sys.executable,
                "-c",
                "print('ready',flush=True);input()",
            ],
            env=self.env,
            cwd=self.root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as first:
            assert first.stdout
            try:
                self.assertEqual(first.stdout.readline().strip(), "ready")
                self.assertNotIn("private-gate-output", self.verify(0, code=1).stdout)
                self.call(
                    "outcome",
                    "parent",
                    "test-a",
                    "unresolved",
                    "--rework",
                    "0",
                    "--check",
                    "early",
                    code=1,
                )
            finally:
                first.communicate("\n", timeout=10)
            self.assertEqual(first.returncode, 0)
