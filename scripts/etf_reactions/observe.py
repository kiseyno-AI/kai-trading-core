"""Isolated news and price evidence. External market data is explicitly opt-in."""

import argparse
import fcntl
import hashlib
import json
import math
import os
import re
import sqlite3
import stat
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
HOME = Path(
    os.environ.get("KAI_REACTION_STATE", Path.home() / ".local/state/kai-etf-reactions")
)
CORE = Path.home() / ".local/share/kai-trading-core/releases"
LEDGER = HOME / "observations.sqlite3"
KST = ZoneInfo("Asia/Seoul")
AGE = timedelta(seconds=90)
MARKETS = {"kospi": "0001", "kosdaq": "1001"}
SCHEMA = """
CREATE TABLE IF NOT EXISTS articles (
 id INTEGER NOT NULL, url_hash TEXT NOT NULL, headline_hash TEXT NOT NULL,
 title TEXT NOT NULL, published TEXT, first_seen TEXT NOT NULL, created TEXT NOT NULL,
 revised TEXT NOT NULL, recorded TEXT NOT NULL, anchor TEXT NOT NULL, valid INTEGER NOT NULL,
 PRIMARY KEY(url_hash,headline_hash,published)
);
CREATE INDEX IF NOT EXISTS article_time ON articles(anchor,recorded);
CREATE INDEX IF NOT EXISTS article_versions ON articles(url_hash);
CREATE TABLE IF NOT EXISTS marks (
 instrument TEXT NOT NULL, source_time TEXT NOT NULL, collected TEXT NOT NULL,
 recorded TEXT NOT NULL, value REAL NOT NULL, series TEXT NOT NULL, PRIMARY KEY(instrument,source_time)
);
CREATE TABLE IF NOT EXISTS unverified_bars (
 instrument TEXT NOT NULL, series TEXT NOT NULL, provider_stamp TEXT NOT NULL,
 collected TEXT NOT NULL, recorded TEXT NOT NULL, value REAL NOT NULL,
 PRIMARY KEY(instrument,series,provider_stamp)
);
CREATE TABLE IF NOT EXISTS samples (
 recorded TEXT PRIMARY KEY, news_added INTEGER NOT NULL, kospi TEXT, kosdaq TEXT,
 usdkrw TEXT, kospi200_future TEXT
);
CREATE TABLE IF NOT EXISTS cursor (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
"""


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("missing offset")
    return value.astimezone(UTC)


def iso(t):
    return utc(t).isoformat(timespec="microseconds")


def setup(db):
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)


def store_news(db, rows, now):
    count = 0
    for r in sorted(
        rows, key=lambda row: (row["first_seen_at"], row["updated_at"], row["id"])
    ):
        first, created, updated = (
            utc(r[k]) for k in ("first_seen_at", "created_at", "updated_at")
        )
        pub = utc(r["published_at"]) if r["published_at"] else None
        valid = bool(
            pub
            and pub <= max(first, created, updated) <= now
            and created <= updated <= now
        )
        if max(first, updated, created) > now:
            continue  # Revisit on a later sample. Never advance future evidence.
        key = r["url_hash"]
        title = " ".join(r["title"].split())
        if not title or len(key) != 64:
            continue
        digest = hashlib.sha256(title.encode()).hexdigest()
        anchor = max(first, created, updated)
        count += db.execute(
            "INSERT OR IGNORE INTO articles VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                r["id"],
                key,
                digest,
                title,
                iso(pub) if pub else "",
                iso(first),
                iso(created),
                iso(updated),
                iso(now),
                iso(anchor),
                int(valid),
            ),
        ).rowcount
    return count


def read_quotes(path):
    try:
        with open(
            path,
            "rb",
            opener=lambda p, f: os.open(p, f | os.O_NOFOLLOW | os.O_NONBLOCK),
        ) as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size > 8192
            ):
                return {}
            data = json.loads(stream.read(8193))
            return data if isinstance(data, dict) else {}
    except (OSError, ValueError, RecursionError):
        return {}


def save_tick(db, name, ts, receipt, now, price, series):
    if type(price) not in (float, int) or not math.isfinite(price) or price <= 0:
        return "unverified"
    if not ts <= receipt <= now:
        return "clock_conflict"
    if now - ts > AGE or ts.astimezone(KST).date() != now.astimezone(KST).date():
        return "stale"
    previous = db.execute(
        "SELECT value,series FROM marks WHERE instrument=? AND source_time=?",
        (name, iso(ts)),
    ).fetchone()
    if previous:
        return (
            "duplicate"
            if tuple(previous) == (price, series)
            else "conflicting_revision"
        )
    db.execute(
        "INSERT INTO marks VALUES(?,?,?,?,?,?)",
        (name, iso(ts), iso(receipt), iso(now), price, series),
    )
    return "observed"


def adapter(db, name, item, now):
    try:
        code, source = item["instrument"], item["source"]
        if not all(re.fullmatch("[a-zA-Z0-9_.-]{2,48}", k) for k in (code, source)):
            return "unverified"
        ts, received = utc(item["source_time"]), utc(item["received_at"])
        if name == "usdkrw":
            if code != "USDKRW":
                return "unverified"
            series = source + "|" + code
        else:
            expiry = date.fromisoformat(item["expiry"])
            if (
                expiry < ts.astimezone(KST).date()
                or item["underlying"] != "KOSPI200"
                or not any(k.isdigit() for k in code)
                or code in ("KOSPI200", "069500", "122630")
            ):
                return "unverified"
            series = source + "|" + code + "|" + expiry.isoformat()
        # Keep ambiguous broker bar clocks separate until the convention and
        # timezone have been reconciled against live ticks for each instrument.
        if "provider_stamp" in item or source.startswith("KIS-"):
            stamp = item["provider_stamp"]
            value = item["value"]
            if (
                not re.fullmatch("[0-9]{14}", stamp)
                or type(value) not in (int, float)
                or not math.isfinite(value)
                or value <= 0
                or not ts <= received <= now
                or now - ts > AGE
            ):
                return "unverified"
            db.execute(
                "INSERT OR IGNORE INTO unverified_bars VALUES(?,?,?,?,?,?)",
                (name, series, stamp, iso(received), iso(now), value),
            )
            return "clock_unverified"
        return save_tick(db, name, ts, received, now, item["value"], series)
    except (TypeError, AttributeError, KeyError, ValueError, OverflowError):
        return "unverified"


def index_fields(name, row):
    try:
        leg = row["index_leg"]
        price = row["value"]
        if (
            row["index_code"] != MARKETS[name]
            or leg["status"] != "ready"
            or leg["observation_payload_match"] is not True
            or leg.get("error")
            or type(price) not in (float, int)
            or not math.isfinite(price)
            or price <= 0
        ):
            return "unverified"
        ts, receipt = utc(leg["provider_observed_at"]), utc(leg["collected_at"])
        if ts != utc(row["provider_observed_at"]):
            return "clock_conflict"
        return ts, receipt, price
    except (TypeError, AttributeError, KeyError, ValueError, OverflowError):
        return "missing"


def store_mark(db, name, row, now):
    data = index_fields(name, row)
    if isinstance(data, str):
        return data
    ts, receipt, price = data
    return save_tick(db, name, ts, receipt, now, price, "KIS|" + MARKETS[name])


def fetch_intraday(now):
    # Only this sibling is imported. The writable observation directory is never on sys.path.
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "market_feed", HERE / "market_feed.py"
    )
    if spec is None or spec.loader is None:
        return {}
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.collect_quotes(now, True, HOME)


def live_quotes(payload, now):
    day = now.astimezone(KST)
    if day.weekday() >= 5 or not 540 <= day.hour * 60 + day.minute < 930:
        return {}
    x = index_fields("kospi", (payload.get("markets") or {}).get("kospi"))
    if isinstance(x, str):
        return {}
    ts, received, _ = x
    if not ts <= received <= now or now - ts > AGE:
        return {}
    try:
        return fetch_intraday(now)
    except Exception as exc:  # noqa: BLE001 -- optional feed failures cannot discard local news.
        print("market feed unavailable", type(exc).__name__, file=sys.stderr)
        return {}


def persist(db, rows, payload, timestamp, quotes=None):
    now = utc(timestamp)
    markets = payload.get("markets") or {}
    count = store_news(db, rows, now)
    states = {name: store_mark(db, name, markets.get(name), now) for name in MARKETS}
    states.update(
        usdkrw="daily_only" if payload.get("usd_krw") else "missing",
        kospi200_future="no_intraday_source",
    )
    for name in ("usdkrw", "kospi200_future"):
        if quotes and name in quotes:
            states[name] = adapter(db, name, quotes[name], now)
    db.execute(
        "INSERT INTO samples VALUES(?,?,?,?,?,?)", (iso(now), count, *states.values())
    )
    return dict(recorded=iso(now), news_added=count, **states)


def point(db, name, anchor, cutoff, minutes):
    goal = anchor + timedelta(minutes=minutes)
    pre = minutes == 0
    if cutoff < goal:
        return {"status": "pending", "return_pct": None}
    lo, hi = (goal - AGE, goal) if pre else (goal, goal + AGE)
    sql = (
        "SELECT source_time,recorded,value,series FROM marks WHERE instrument=? AND source_time>=? "
        "AND source_time"
        + ("<" if pre else "<=")
        + "? AND recorded<=? ORDER BY source_time "
        + ("DESC" if pre else "ASC")
        + " LIMIT 1"
    )
    row = db.execute(
        sql, (name, iso(lo), iso(hi), iso(min(anchor if pre else cutoff, cutoff)))
    ).fetchone()
    if (
        not row
        or utc(row["source_time"]).astimezone(KST).date()
        != anchor.astimezone(KST).date()
    ):
        status = "pending" if not pre and cutoff < hi + AGE else "unavailable"
        return {"status": status, "return_pct": None}
    return dict(row, status="observed")


def reactions(db, cutoff, since):
    cutoff, since = utc(cutoff), utc(since)
    sql = (
        "SELECT id,url_hash,headline_hash,published,first_seen,revised,recorded,anchor FROM articles "
        "WHERE valid=1 AND anchor>=? AND anchor<=? AND recorded<=? ORDER BY anchor,id"
    )
    for row in db.execute(sql, (iso(since), iso(cutoff), iso(cutoff))):
        result = dict(row)
        anchor = utc(row["anchor"])
        for name in (*MARKETS, "usdkrw", "kospi200_future"):
            if (
                name not in MARKETS
                and not db.execute(
                    "SELECT 1 FROM marks WHERE instrument=? AND source_time>=? AND source_time<=? AND recorded<=? LIMIT 1",
                    (
                        name,
                        iso(anchor - AGE),
                        iso(anchor + timedelta(minutes=62)),
                        iso(cutoff),
                    ),
                ).fetchone()
            ):
                result[name] = "no_intraday_source"
                continue
            pre = point(db, name, anchor, cutoff, 0)
            result[name] = {"before": pre}
            for h in (5, 30, 60):
                after = point(db, name, anchor, cutoff, h)
                if after.get("value"):
                    after.update(
                        return_pct=100 * (after["value"] / pre["value"] - 1)
                        if pre.get("value")
                        else None
                    )
                    if pre.get("value") is None:
                        after["status"] = "missing_baseline"
                    elif pre["series"] != after["series"]:
                        after.update(status="source_changed", return_pct=None)
                result[name]["m" + str(h)] = after
        yield result


def due(now, last):
    kr = now.astimezone(KST)
    daytime = kr.weekday() < 5 and 510 <= kr.hour * 60 + kr.minute <= 945
    return last is None or now - last >= timedelta(seconds=45 if daytime else 290)


def local_connection():
    import plistlib

    import psycopg
    from psycopg.rows import dict_row
    from sqlalchemy.engine import make_url

    config = Path.home() / "Library/LaunchAgents/com.kiseyno.kai-trading-core-api.plist"
    release = Path(plistlib.loads(config.read_bytes())["WorkingDirectory"]).resolve(
        strict=True
    )
    if (
        release.parent.parent.parent != CORE
        or release.parts[-2:] != ("apps", "api")
        or not re.fullmatch("[0-9a-f]{40}", release.parent.parent.name)
    ):
        raise RuntimeError("unrecognized core release")
    sys.path.insert(0, str(release))
    from app.core.settings import Settings

    settings = Settings(_env_file=release / ".env")

    if settings.database_url:
        url = make_url(settings.database_url)
        host = url.host
        args = {
            "port": url.port,
            "user": url.username,
            "password": url.password,
            "dbname": url.database,
        }
    else:
        host = settings.postgres_host
        args = {
            "port": settings.postgres_port,
            "user": settings.postgres_user,
            "password": settings.postgres_password,
            "dbname": settings.postgres_db,
        }
    if host not in {"127.0.0.1", "localhost"}:
        raise RuntimeError("local db required")
    return psycopg.Connection[dict].connect(
        host="127.0.0.1",
        hostaddr="127.0.0.1",
        connect_timeout=2,
        row_factory=dict_row,
        application_name="kai_research_observer",
        options="-c default_transaction_read_only=on "
        "-c statement_timeout=750 -c lock_timeout=100 -c idle_in_transaction_session_timeout=2500",
        dbname=args["dbname"],
        user=args["user"],
        password=args["password"],
        port=args["port"],
    )


def read_inputs(last, audit):
    # Source inserts are append-only with URL/topic conflict-ignore.
    # Replay one indexed page to catch exceptional late commits and corrections.
    head = "SELECT id,url_hash,title,published_at,first_seen_at,created_at,updated_at FROM public.market_news_items "
    with local_connection() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        if (
            c.execute("SHOW transaction_read_only").fetchone()["transaction_read_only"]
            != "on"
        ):
            raise RuntimeError("read-only required")
        if last is None:
            fresh = c.execute(head + "ORDER BY id DESC LIMIT 1024").fetchall()
        else:
            fresh = c.execute(
                head + "WHERE id>%s ORDER BY id LIMIT 1024", (last,)
            ).fetchall()
        newest = max((r["id"] for r in fresh), default=last or 0)
        # Avoid rescanning the pre-study archive. Headline edits outside the recent
        # 8,192-ID tail and updates hidden by upstream conflict-ignore are unknowable.
        audit = max(audit, (last or 0) - 8192)
        revisited = (
            c.execute(
                head + "WHERE id>%s AND id<=%s ORDER BY id LIMIT 64", (audit, last or 0)
            ).fetchall()
            if last
            else []
        )
        page = revisited[-1]["id"] if len(revisited) == 64 else 0
        snapshot = c.execute(
            "SELECT payload->'markets' AS markets,payload->'usd_krw'->>'status' AS usd_krw "
            "FROM public.current_market_snapshot_cache WHERE cache_key='dashboard'"
        ).fetchone()
    return fresh + revisited, snapshot or {}, newest, page


def capture(db, force):
    setup(db)
    previous = db.execute("SELECT max(recorded) FROM samples").fetchone()[0]
    if not force and not due(datetime.now(UTC), utc(previous) if previous else None):
        return
    cur = dict(db.execute("SELECT name,value FROM cursor"))
    old_floor = (
        db.execute("SELECT min(id) FROM articles").fetchone()[0]
        if "floor" not in cur
        else None
    )
    if old_floor is not None:
        cur["floor"] = old_floor
    rows, payload, newest, page = read_inputs(
        cur.get("last"), max(cur.get("audit", 0), cur.get("floor", 0) - 1)
    )
    if "floor" not in cur:
        cur["floor"] = min((row["id"] for row in rows), default=0)
    rows = [row for row in rows if row["id"] >= cur["floor"]]
    quotes = read_quotes(HOME / "quotes.json")
    if os.environ.get("KAI_KIS_MARKET_FEED") == "1":
        quotes.update(live_quotes(payload, datetime.now(UTC)))
    with db:
        now = datetime.now(UTC)
        state = persist(db, rows, payload, now, quotes)
        db.executemany(
            "INSERT OR REPLACE INTO cursor VALUES (?,?)",
            [("last", newest), ("audit", page), ("floor", cur["floor"])],
        )
    print(json.dumps(state))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("once", "poll", "export"))
    parser.add_argument("--as-of")
    parser.add_argument("--since")
    args = parser.parse_args()
    if (
        not HOME.is_absolute()
        or HOME.is_symlink()
        or HOME.resolve().is_relative_to(HERE)
    ):
        raise PermissionError("invalid observer directory")
    HOME.mkdir(mode=0o700, parents=True, exist_ok=True)
    if HOME.stat().st_uid != os.getuid() or HOME.stat().st_mode & 0o077:
        raise PermissionError("unsafe collector path")
    if LEDGER.is_symlink() or (
        LEDGER.exists()
        and (LEDGER.stat().st_mode & 0o077 or LEDGER.stat().st_uid != os.getuid())
    ):
        raise PermissionError("unsafe ledger")
    if args.command == "export":
        cutoff = utc(args.as_of) if args.as_of else datetime.now(UTC)
        since = utc(args.since) if args.since else cutoff - timedelta(hours=24)
        if since >= cutoff or cutoff > datetime.now(UTC):
            raise ValueError("invalid range")
        db = sqlite3.connect(LEDGER.as_uri() + "?mode=ro", uri=True)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN")
            for row in reactions(db, cutoff, since):
                print(json.dumps(row, allow_nan=False))
        finally:
            db.close()
    else:
        with (HOME / "poll.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            db = sqlite3.connect(LEDGER, timeout=2)
            try:
                capture(db, args.command == "once")
            finally:
                db.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:  # noqa: BLE001 -- keep private driver errors out of launchd logs.
        # Exception text from database drivers can contain connection details.
        print("observer unavailable", type(error).__name__, file=sys.stderr)
        sys.exit(1)
