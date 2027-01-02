"""Local, project-scoped memory for tested changes to Codex workflows (Python 3.11+)."""

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import tomllib
from pathlib import Path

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


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    recall = commands.add_parser("recall", help="Get the latest results for this project")
    recall.add_argument("role", nargs="?", type=label)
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
    return parser.parse_args()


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
                if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
                    raise ValueError
                settings = tomllib.loads(path.read_text())
                if "model" in settings and settings["model"] not in available:
                    name = scope if path == config else label(settings["name"])
                    model = label(settings["model"])
                    warnings.append(f"{name}: model {model} absent from cache")
            except (OSError, ValueError, KeyError, TypeError, argparse.ArgumentTypeError):
                warnings.append(f"Could not check a {scope} Codex configuration file.")
    return warnings[:12]


def recall(db, project, role, session):
    # A newer result supersedes older advice for the same issue. Pending trials never win.
    rows = db.execute(
        """
        WITH ranked AS (
            SELECT t.id, t.role, t.issue, t.model, t.cause, t.change, t.expect,
                   t.session, j.result, j.observed, j.evidence, j.created, j.rowid AS seq,
                   row_number() OVER (PARTITION BY t.role, t.issue ORDER BY j.rowid DESC) AS n
            FROM trial t JOIN judgment j ON j.trial_id=t.id
            WHERE project=? AND (? IS NULL OR role IN (?, 'team'))
        )
        SELECT * FROM ranked WHERE n=1
        ORDER BY (session=? AND session!='') DESC, seq DESC LIMIT 8
    """,
        (project, role, role, session),
    )
    result: dict[str, list[dict]] = {"use": [], "avoid": []}
    for row in rows:
        item = dict(row)
        for field in ("seq", "n", "session"):
            item.pop(field)
        result["use" if item.pop("result") == "pass" else "avoid"].append(item)
    return result


def run(args):
    project, root = project_paths()
    thread = os.environ.get("CODEX_THREAD_ID")
    session = digest(thread) if thread else ""
    if args.action in ("recall", "history"):
        if not DB.exists():
            if args.action == "history":
                return []
            return {"use": [], "avoid": [], "warnings": model_warnings(root)}
        db = sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)
        db.row_factory = sqlite3.Row
        if args.action == "history":
            rows = db.execute(
                """
                SELECT t.id, t.session, t.model, t.cause, t.change, t.expect, t.created,
                       j.session AS review_session, j.result, j.observed, j.evidence,
                       j.created AS reviewed
                FROM trial t LEFT JOIN judgment j ON j.trial_id=t.id
                WHERE t.project=? AND t.role=? AND t.issue=?
                ORDER BY coalesce(j.created,t.created) DESC, j.rowid DESC, t.id DESC LIMIT 20
            """,
                (project, args.role, args.issue),
            )
            return [dict(row) for row in rows]
        return {**recall(db, project, args.role, session), "warnings": model_warnings(root)}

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
            return {"id": row.lastrowid, "status": "pending"}
        saved = db.execute(
            """
            INSERT INTO judgment(trial_id,session,result,observed,evidence)
            SELECT id,?,?,?,? FROM trial WHERE id=? AND project=?
        """,
            (session, args.result, args.observed, args.check, args.id, project),
        )
        if not saved.rowcount:
            raise SystemExit("No matching trial in this project")
        return {"id": args.id, "status": args.result}


if __name__ == "__main__":
    os.umask(0o077)
    print(json.dumps(run(arguments()), ensure_ascii=False))
