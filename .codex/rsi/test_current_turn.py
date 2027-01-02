import json
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path

from current_turn import context


class CurrentTurnTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        self.state = self.home / "state_5.sqlite"
        self.history = self.home / "thread_history_1.sqlite"
        self.now = int(time.time())
        with closing(sqlite3.connect(self.state)) as db:
            db.executescript("""
                CREATE TABLE threads(id TEXT PRIMARY KEY, thread_source TEXT, archived INTEGER);
                INSERT INTO threads VALUES ('owner','user',0),('other','user',0),
                    ('child','subagent',0),('past','user',1);
            """)
        with closing(sqlite3.connect(self.history)) as db:
            db.executescript("""
                CREATE TABLE thread_turns(thread_id, turn_id, rollout_ordinal, status,
                    completed_at, first_user_item_id);
                CREATE TABLE thread_items(thread_id, turn_id, item_id, item_type, item_json);
            """)

    def add(self, thread, ordinal, *, status="inProgress", kind="userMessage", text="백테스트", days=0):
        turn = f"turn-{ordinal}"
        item = json.dumps({"content": [{"text": text}]}, ensure_ascii=False)
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute(
                "INSERT INTO thread_turns VALUES (?,?,?,?,?,?)",
                (thread, turn, ordinal, status, self.now - days * 86400, "first"),
            )
            db.execute(
                "INSERT INTO thread_items VALUES (?,?,?,?,?)", (thread, turn, "first", kind, item)
            )

    def test_no_content_read_by_default_and_no_child_or_archived_access(self):
        for thread in ("owner", "child", "past"):
            self.add(thread, 1)
        with closing(sqlite3.connect(self.history)) as db:
            db.execute("ALTER TABLE thread_items DROP COLUMN item_json")
        self.assertEqual(context(self.home, "owner"), ("turn-1", "general", []))
        for thread in ("", "unknown", "child", "past"):
            self.assertEqual(context(self.home, thread, classify_active=True), (None, "general", []))

    def test_only_current_first_message_can_supply_a_hint_with_explicit_opt_in(self):
        self.add("other", 2, text="Python")
        self.add("owner", 1, status="completed", text="공식 문서")
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute(
                "INSERT INTO thread_items VALUES ('owner', 'turn-2', 'next', 'userMessage', ?)",
                (json.dumps({"content": [{"text": "risk"}]}),),
            )
        self.add("owner", 2, text="모델링 " + "x" * 2048 + " API private")
        self.assertEqual(context(self.home, "owner"), ("turn-2", "general", []))
        self.assertEqual(context(self.home, "owner", classify_active=True), ("turn-2", "modeling", []))
        self.add("owner", 3, kind="agentMessage")
        self.assertEqual(context(self.home, "owner", classify_active=True), ("turn-3", "general", []))
        self.add("owner", 4, status="completed")
        self.assertEqual(context(self.home, "owner", classify_active=True), (None, "general", []))

    def test_only_recent_completed_work_counts_and_result_is_limited(self):
        for n in range(24):
            self.add("owner", n, status="completed", kind="fileChange" if n % 2 else "subAgentActivity")
        self.add("owner", 24, status="completed", kind="fileChange", days=8)
        self.add("owner", 25, status="completed", kind="commandExecution")
        self.add("owner", 26, status="failed", kind="fileChange")
        self.add("owner", 27, status="completed")
        self.add("other", 27, status="completed", kind="fileChange")
        self.add("owner", 28, kind="subAgentActivity")
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("INSERT INTO thread_items VALUES ('owner','turn-23','second','fileChange',NULL)")
            db.execute("ALTER TABLE thread_items DROP COLUMN item_json")
        self.assertEqual(
            context(self.home, "owner"), ("turn-28", "general", [f"turn-{n}" for n in range(23, 3, -1)])
        )

    def test_missing_denied_and_unsupported_databases_fail_closed(self):
        self.add("owner", 1)
        self.add("child", 1)
        self.assertEqual(context(self.home, "child", classify_active=True), (None, "general", []))
        before = {file.name: file.read_bytes() for file in self.home.iterdir()}
        for file in (self.history, self.state):
            file.chmod(0o400)
        self.assertEqual(context(self.home, "owner", classify_active=True), ("turn-1", "validation", []))
        self.assertEqual({file.name: file.read_bytes() for file in self.home.iterdir()}, before)
        alternate = self.history.rename(self.home / "other.sqlite")
        self.history.symlink_to(alternate)
        self.assertEqual(context(self.home, "owner"), (None, "general", []))
        self.history.unlink()
        alternate.rename(self.history)
        self.history.chmod(0)
        self.assertEqual(context(self.home, "owner"), (None, "general", []))
        self.history.unlink()
        self.assertEqual(context(self.home, "owner"), (None, "general", []))
        self.assertFalse(self.history.exists())
        self.history.write_bytes(b"not a database")
        self.assertEqual(context(self.home, "owner"), (None, "general", []))
        self.state.unlink()
        self.assertEqual(context(self.home, "owner"), (None, "general", []))
        self.assertFalse(self.state.exists())
