"""Read a parent turn and candidate gaps from local Codex metadata. Hash IDs before reporting."""

import sqlite3
import stat
import time
from contextlib import closing, contextmanager
from pathlib import Path

from routing import classify


@contextmanager
def _reader(path: Path):
    mode = path.lstat().st_mode
    if not stat.S_ISREG(mode) or not mode & 0o444:
        raise OSError("Unavailable database")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.2)) as db:
        db.executescript("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN;")
        yield db


def thread_state(home: Path, thread: str) -> str:
    """An absent App database permits CLI labels but provides no automatic context."""
    if thread:
        try:
            with _reader(home / "state_5.sqlite") as state:
                row = state.execute(
                    "SELECT thread_source,archived FROM threads WHERE id=?", (thread,)
                ).fetchone()
                if row:
                    if row[1] or row[0] == "subagent":
                        return "blocked"
                    if row == ("user", 0):
                        return "parent"
        except (OSError, ValueError, sqlite3.Error):
            pass
    return "unknown"


def context(
    home: Path, thread: str, *, classify_active: bool = False
) -> tuple[str | None, str, list[str]]:
    if thread_state(home, thread) != "parent":
        return None, "general", []
    try:
        with _reader(home / "thread_history_1.sqlite") as history:
            latest = history.execute(
                """SELECT turn_id, status, first_user_item_id FROM thread_turns
                       WHERE thread_id=? ORDER BY rollout_ordinal DESC LIMIT 1""",
                (thread,),
            ).fetchone()
            active = latest[0] if latest and latest[1] == "inProgress" else None
            kind = "general"
            if active and classify_active:
                item = history.execute(
                    """SELECT CASE WHEN json_valid(item_json) THEN
                             CASE WHEN json_type(item_json, '$.content[0].text')='text'
                               THEN substr(json_extract(item_json, '$.content[0].text'), 1, 2048) END END
                           FROM thread_items WHERE thread_id=? AND turn_id=? AND item_id=?
                             AND item_type='userMessage' LIMIT 1""",
                    (thread, active, latest[2]),
                ).fetchone()
                if item and item[0]:
                    kind = classify(item[0])
            # A change or delegation is a reason to check for missing evidence, never a verdict.
            now = int(time.time())
            candidates = history.execute(
                """SELECT t.turn_id FROM thread_turns t
                       WHERE t.thread_id=? AND t.status='completed' AND t.completed_at BETWEEN ? AND ?
                         AND EXISTS (SELECT 1 FROM thread_items i
                                     WHERE i.thread_id=t.thread_id AND i.turn_id=t.turn_id
                                       AND i.item_type IN ('fileChange','subAgentActivity'))
                       ORDER BY t.completed_at DESC, t.rollout_ordinal DESC LIMIT 20""",
                (thread, now - 7 * 86400, now),
            )
            return active, kind, [row[0] for row in candidates]
    except (OSError, ValueError, sqlite3.Error):
        return None, "general", []
