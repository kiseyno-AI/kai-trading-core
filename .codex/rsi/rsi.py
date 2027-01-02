"""Local, project-scoped memory for tested changes to Codex workflows (Python 3.11+)."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tomllib
from pathlib import Path

from current_turn import context, thread_state
from routing import KINDS, route

HOME = Path(os.environ.get("CODEX_HOME", Path.home() / ".codex"))
if not HOME.is_absolute():
    raise SystemExit("CODEX_HOME must be an absolute path outside the project")
DB = HOME / "rsi" / "state" / "history.sqlite3"


def label(value):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}", value):
        raise argparse.ArgumentTypeError("Use a short role, model or issue name")
    return value


def summary(value):
    value = value.strip()
    if not value or len(value) > 240 or not value.isprintable():
        raise argparse.ArgumentTypeError("Use a single sanitized line of 1-240 characters")
    return value


def task_ref(value):
    return value if re.fullmatch(r"@[0-9a-f]{24}", value) else label(value)


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    recall = commands.add_parser("recall", help="Get the latest results for this project")
    recall.add_argument("role", nargs="?", type=label)
    recall.add_argument("--kind", choices=KINDS)
    begin = commands.add_parser("begin", help="Track the current parent task and assign its roles")
    begin.add_argument("--task", type=label)
    begin.add_argument("--kind", choices=KINDS)
    verify = commands.add_parser("verify", help="Run an explicit final acceptance check after --")
    verify.add_argument("task", type=task_ref)
    verify.add_argument("--check", type=label, required=True)
    verify.add_argument("--role", type=label, default="parent")
    verify.add_argument("--rework", type=int, default=0)
    history = commands.add_parser("history", help="Review recent trials for one role and issue")
    history.add_argument("role", type=label)
    history.add_argument("issue", type=label)
    trial = commands.add_parser("trial", help="Propose a change without enabling it")
    trial.add_argument("role", type=label)
    trial.add_argument("issue", type=label)
    trial.add_argument("--model", type=label, required=True)
    for field in ("cause", "change", "expect"):
        trial.add_argument("--" + field, type=summary, required=True)
    judge = commands.add_parser("judge", help="Append a verification result or regression")
    judge.add_argument("id", type=int)
    judge.add_argument("result", choices=("pass", "fail"))
    judge.add_argument("--observed", type=summary, required=True)
    judge.add_argument("--check", type=summary, required=True)
    share = commands.add_parser("share", help="Publish a sanitized lesson or withdraw it with session")
    share.add_argument("id", type=int)
    share.add_argument("scope", choices=("session", "project", "global"))
    share.add_argument("--lesson", type=summary)
    outcome = commands.add_parser("outcome", help="Record a measured parent task once")
    outcome.add_argument("role", type=label)
    outcome.add_argument("task", type=task_ref)
    outcome.add_argument("result", choices=("first_pass", "reworked", "unresolved"))
    outcome.add_argument("--rework", type=int, required=True)
    outcome.add_argument("--check", type=summary, required=True)
    argv = sys.argv[1:]
    command = []
    if argv[:1] == ["verify"] and "--" in argv:
        split = argv.index("--")
        argv, command = argv[:split], argv[split + 1 :]
    args = parser.parse_args(argv)
    if args.action in ("verify", "outcome") and not 0 <= args.rework < 2**31:
        parser.error("Supply a non-negative rework count below 2^31")
    if args.action == "verify":
        if not command:
            parser.error("Supply an acceptance command after --")
        args.command = command
    if (
        args.action == "outcome"
        and args.result != "unresolved"
        and (args.result == "first_pass") != (args.rework == 0)
    ):
        parser.error("Use first_pass for zero rework or reworked for one or more fixes")
    if args.action == "share" and (args.scope == "session") == bool(args.lesson):
        parser.error("Supply --lesson only when sharing to project or global")
    return args


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()[:24]


def project_paths():
    git = subprocess.run(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir", "--show-toplevel"],
        check=False,
        capture_output=True,
        text=True,
        timeout=5,
    )
    if git.returncode:
        return digest(str(Path.cwd())), Path.cwd()
    common, root = git.stdout.splitlines()
    if DB.resolve().is_relative_to(Path(root).resolve()):
        raise SystemExit("Keep the Codex improvement database outside the project")
    return digest(str(Path(common).resolve())), Path(root)


def settings_at(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
        raise ValueError
    return tomllib.loads(path.read_text())


def inherited_roles(root):
    roles = set()
    for path in (root / ".codex/agents").glob("*.toml"):
        try:
            settings = settings_at(path)
            if "model" not in settings:
                roles.add(label(settings["name"]))
        except (OSError, ValueError, KeyError, TypeError, argparse.ArgumentTypeError):
            continue
    return roles


def model_warnings(root):
    """Advisory only. A local catalog can be stale or missing."""
    try:
        cache = json.loads((HOME / "models_cache.json").read_text())
        available = {entry["slug"] for entry in cache["models"]}
    except (OSError, ValueError, TypeError, KeyError):
        return ["No local model catalog. Verify explicit role models before use."]
    warnings = []
    for scope, directory in (("user", HOME), ("project", root / ".codex")):
        config = directory / "config.toml"
        files = [config] if config.exists() else []
        files.extend(sorted((directory / "agents").glob("*.toml")))
        for path in files:
            try:
                settings = settings_at(path)
                if "model" in settings and settings["model"] not in available:
                    name = scope if path == config else label(settings["name"])
                    model = label(settings["model"])
                    warnings.append(f"{name}: model {model} absent from cache")
            except (OSError, ValueError, KeyError, TypeError, argparse.ArgumentTypeError):
                warnings.append(f"Could not check a {scope} Codex configuration file.")
    return warnings[:12]


def recall(db, project, role, session):
    # Partition after visibility checks. A portable lesson cannot displace local experience.
    rows = db.execute(
        """
        WITH ranked AS (
            SELECT t.id, t.role, t.issue, t.model, t.cause, t.change, t.expect,
                   coalesce(s.scope,'project') AS scope, s.lesson,
                   (t.project=:project AND t.session=:session AND t.session!='') AS own,
                   j.result, j.observed, j.evidence, j.created, j.rowid AS seq,
                   row_number() OVER (
                       PARTITION BY t.role, t.issue ORDER BY (t.project=:project) DESC,
                       (s.scope='session') IS TRUE DESC, j.rowid DESC
                   ) AS n
            FROM trial t JOIN judgment j ON j.trial_id=t.id LEFT JOIN trial_scope s ON s.trial_id=t.id
            WHERE (:role IS NULL OR role IN (:role, 'team')) AND (
                (t.project=:project AND (s.trial_id IS NULL OR (t.session=:session AND t.session!='')))
                OR (s.lesson IS NOT NULL AND (s.scope='global' OR (s.scope='project' AND t.project=:project)))
            )
        )
        SELECT * FROM ranked WHERE n=1 ORDER BY own DESC, seq DESC LIMIT 8
    """,
        {"project": project, "session": session, "role": role},
    )
    result: dict[str, list[dict]] = {"use": [], "avoid": []}
    for row in rows:
        if row["lesson"] is not None and not row["own"]:
            item = {key: row[key] for key in ("id", "role", "issue", "scope")}
            item["change"] = row["lesson"]
        else:
            item = dict(row)
            for field in ("seq", "n", "own", "result", "lesson"):
                del item[field]
        result["use" if row["result"] == "pass" else "avoid"].append(item)
    return result


def assignment(db, project, session, root, thread, args):
    roles = inherited_roles(root)
    core = {"quant-analyst", "trading_core_api_specialist"} <= roles
    active, inferred, recent = context(HOME, thread, classify_active=core and not args.kind)
    turn = digest(active) if active else None
    kind = args.kind or inferred
    scope = (project, session)
    tracking = db is not None and db.execute("SELECT 1 FROM sqlite_master WHERE name='work'").fetchone()
    if tracking and turn and not args.kind:
        assigned = db.execute(
            "SELECT kind FROM work WHERE project=? AND session=? AND turn=?", (*scope, turn)
        ).fetchone()
        if assigned:
            kind = assigned[0]
    plan = {}
    if args.action == "begin":
        if not turn and not args.task:
            raise SystemExit("No active user turn. Supply a unique --task label.")
        task = digest(args.task or f"turn-{turn}")
        key = (*scope, task)
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM outcome WHERE project=? AND session=? AND task=?", key).fetchone():
            raise SystemExit("This task already has a final outcome")
        db.execute(
            """INSERT INTO work(project,session,task,kind,turn) VALUES (?,?,?,?,?)
               ON CONFLICT DO NOTHING""",
            (*key, kind, turn),
        )
        row = db.execute(
            "SELECT kind,turn FROM work WHERE project=? AND session=? AND task=?", key
        ).fetchone()
        if row is None or row != (kind, turn):
            raise SystemExit("This turn or task already has a different assignment. Check recall.")
        plan["task"] = "@" + task

    pending = []
    checks: list[dict] = []
    kinds: dict[str, dict[str, int]] = {}
    scores: dict[str, tuple[int, int]] = {}
    missing = {digest(item) for item in recent}
    if tracking:
        missing.difference_update(
            row[0] for row in db.execute("SELECT turn FROM work WHERE session=?", (session,))
        )
        for task, category, failures, failed, role, result, rework, evidence in db.execute(
            """SELECT task,kind,failures,last_failed,role,result,rework,evidence FROM work
               LEFT JOIN outcome USING(project,session,task)
               WHERE project=? AND session=? ORDER BY outcome.rowid DESC,work.rowid DESC""",
            scope,
        ):
            if not result:
                pending.append(
                    {
                        "task": "@" + task,
                        "kind": category,
                        "failed_checks": failures,
                        "last_failed": failed,
                    }
                )
                continue
            stats = kinds.setdefault(category, {"total": 0, "first": 0, "rework": 0, "unresolved": 0})
            stats["total"] += 1
            stats["first"] += result == "first_pass"
            stats["rework"] += rework
            stats["unresolved"] += result == "unresolved"
            if category == kind and len(checks) < 3:
                checks.append({"role": role, "result": result, "check": evidence, "last_failed": failed})
            if category == kind and role in roles:
                wins, total = scores.get(role, (0, 0))
                scores[role] = (wins + (result == "first_pass"), total + 1)
    plan.update(
        kind=kind,
        route=route(kind, roles, scores),
        profile={
            "kinds": kinds,
            "recent": checks,
            "pending": len(pending),
            "open": pending[:8],
            "unlinked_candidates": len(missing),
        },
    )
    return plan


def work_key(project, session, task):
    return (project, session, task[1:] if task.startswith("@") else digest(task))


def record_outcome(db, project, session, args):
    key = work_key(project, session, args.task)
    work = db.execute(
        "SELECT failures FROM work WHERE project=? AND session=? AND task=?", key
    ).fetchone()
    if not work and args.task.startswith("@"):
        raise SystemExit("No matching task in this project and session")
    if work and args.rework < work[0] - (args.result == "unresolved"):
        raise SystemExit("Include preceding corrections in --rework")
    values = (args.role, args.result, args.rework, args.check)
    inserted = db.execute(
        """
        INSERT INTO outcome(project,session,task,role,result,rework,evidence) VALUES (?,?,?,?,?,?,?)
        ON CONFLICT(project,session,task) DO NOTHING
        """,
        key + values,
    )
    if inserted.rowcount:
        return {"status": "recorded"}
    prior = db.execute(
        "SELECT role,result,rework,evidence FROM outcome WHERE project=? AND session=? AND task=?", key
    ).fetchone()
    if prior != values:
        raise SystemExit("A different outcome was already recorded for this task")
    return {"status": "duplicate"}


def verify(db, project, session, args):
    key = work_key(project, session, args.task)
    row = db.execute(
        """SELECT failures FROM work LEFT JOIN outcome USING(project,session,task)
           WHERE project=? AND session=? AND task=? AND outcome.task IS NULL""",
        key,
    ).fetchone()
    if not row:
        raise SystemExit("No open task in this project and session. Check recall.")
    # Never hold a ledger write lock during the user's command or parse its output.
    try:
        status = subprocess.run(args.command, check=False, umask=args.original_umask).returncode
    except OSError as error:
        raise SystemExit(
            f"Cannot start acceptance command ({type(error).__name__}). Task stays open."
        ) from None
    if status:
        if status == 1:
            db.execute(
                """UPDATE work SET failures=failures+1,last_failed=? WHERE project=? AND session=? AND task=?""",
                (args.check, *key),
            )
            db.commit()
        raise SystemExit(status if status > 0 else 128 - status)
    args.rework = max(args.rework, row[0])
    args.result = "reworked" if args.rework else "first_pass"
    args.check += " passed"
    return record_outcome(db, project, session, args)


def run(args):
    project, root = project_paths()
    thread = os.environ.get("CODEX_THREAD_ID", "").strip()
    session = digest(thread) if thread else ""
    if args.action in ("recall", "history"):
        if not DB.exists():
            if args.action == "history":
                return []
            return {
                "use": [],
                "avoid": [],
                "warnings": model_warnings(root),
                **assignment(None, project, session, root, thread, args),
            }
        db = sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)
        db.row_factory = sqlite3.Row
        # Readers can use the original two-table ledger without migrating or writing it.
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='trial_scope'").fetchone():
            db.execute("CREATE TEMP TABLE trial_scope(trial_id INTEGER, scope TEXT, lesson TEXT)")
        if args.action == "history":
            rows = db.execute(
                """
                SELECT t.id, t.session, t.model, t.cause, t.change, t.expect, t.created,
                       j.session AS review_session, j.result, j.observed, j.evidence,
                       j.created AS reviewed
                FROM trial t LEFT JOIN judgment j ON j.trial_id=t.id LEFT JOIN trial_scope s ON s.trial_id=t.id
                WHERE t.project=? AND t.role=? AND t.issue=?
                  AND (s.trial_id IS NULL OR (t.session=? AND t.session!=''))
                ORDER BY coalesce(j.created,t.created) DESC, j.rowid DESC, t.id DESC LIMIT 20
            """,
                (project, args.role, args.issue, session),
            )
            return [dict(row) for row in rows]
        return {
            **recall(db, project, args.role, session),
            "warnings": model_warnings(root),
            **assignment(db, project, session, root, thread, args),
        }

    if not session:
        raise SystemExit("No CODEX_THREAD_ID. Skipping private memory writes.")
    if thread_state(HOME, thread) == "blocked":
        raise SystemExit("Child and archived threads cannot record parent work")
    DB.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with sqlite3.connect(DB) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS trial (
            id INTEGER PRIMARY KEY, project TEXT, session TEXT, role TEXT, issue TEXT,
            model TEXT, cause TEXT, change TEXT, expect TEXT, created TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS judgment (
            trial_id INTEGER, session TEXT, result TEXT, observed TEXT,
            evidence TEXT, created TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS trial_scope (
            trial_id INTEGER PRIMARY KEY, scope TEXT NOT NULL, lesson TEXT
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS outcome (
            project TEXT NOT NULL, session TEXT NOT NULL, task TEXT NOT NULL,
            role TEXT NOT NULL, result TEXT NOT NULL, rework INTEGER NOT NULL,
            evidence TEXT NOT NULL, created TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(project,session,task)
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS work (
            project TEXT NOT NULL, session TEXT NOT NULL, task TEXT NOT NULL,
            kind TEXT NOT NULL, turn TEXT, failures INTEGER NOT NULL DEFAULT 0, last_failed TEXT,
            PRIMARY KEY(project,session,task), UNIQUE(session,turn)
        )""")
        if args.action == "begin":
            return assignment(db, project, session, root, thread, args)
        if args.action in ("verify", "outcome"):
            # Keep other sessions writable during long checks. The OS releases this lock on exit.
            with DB.with_name(f"{session}.lock").open("a") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise SystemExit("Another final check is active in this session") from None
                with db:
                    if args.action == "verify":
                        return verify(db, project, session, args)
                    return record_outcome(db, project, session, args)
        if args.action == "trial":
            row = db.execute(
                """
                INSERT INTO trial(project,session,role,issue,model,cause,change,expect)
                VALUES (?,?,?,?,?,?,?,?)
            """,
                (
                    project,
                    session,
                    args.role,
                    args.issue,
                    args.model,
                    args.cause,
                    args.change,
                    args.expect,
                ),
            )
            db.execute("INSERT INTO trial_scope(trial_id,scope) VALUES (?, 'session')", (row.lastrowid,))
            return {"id": row.lastrowid, "status": "pending"}
        if args.action == "share":
            saved = db.execute(
                """
                UPDATE trial_scope SET scope=?, lesson=?
                WHERE trial_id=? AND trial_id IN (SELECT id FROM trial WHERE project=? AND session=?)
                  AND (?='session' OR (
                      SELECT result FROM judgment WHERE trial_id=? ORDER BY rowid DESC LIMIT 1
                  )='pass')
                """,
                (args.scope, args.lesson, args.id, project, session, args.scope, args.id),
            )
            if not saved.rowcount:
                raise SystemExit("Only a verified trial from this project and session can be shared")
            return {"id": args.id, "scope": args.scope}
        saved = db.execute(
            """
            INSERT INTO judgment(trial_id,session,result,observed,evidence)
            SELECT t.id,?,?,?,? FROM trial t LEFT JOIN trial_scope s ON s.trial_id=t.id
            WHERE t.id=? AND t.project=? AND (s.trial_id IS NULL OR t.session=?)
        """,
            (session, args.result, args.observed, args.check, args.id, project, session),
        )
        if not saved.rowcount:
            raise SystemExit("No matching trial in this project")
        if args.result == "fail":
            db.execute(
                "UPDATE trial_scope SET scope='session', lesson=NULL WHERE trial_id=?", (args.id,)
            )
        return {"id": args.id, "status": args.result}


if __name__ == "__main__":
    original_umask = os.umask(0o077)
    try:
        args = arguments()
        args.original_umask = original_umask
        print(json.dumps(run(args), ensure_ascii=False))
    except (OSError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
        raise SystemExit(f"Local workflow memory unavailable ({type(exc).__name__})") from None
