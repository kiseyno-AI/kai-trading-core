"""Optional two-instrument, quote-only KIS path. No OAuth, token writes, trading or retries."""

import fcntl
import io
import json
import math
import os
import re
import sqlite3
import stat
import sys
import zipfile
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
MEMBER = "fo_idx_code_mts.mst"
MASTER = "https://new.real.download.dws.co.kr/common/master/" + MEMBER + ".zip"
ORIGIN = "https://openapi.koreainvestment.com:9443"
FUTURE = "kospi200_future"
FX = "usdkrw"
MINUTE = timedelta(minutes=1)
COOLDOWN = 930


def _parse(blob, today, is_session):
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        if (
            archive.namelist() != [MEMBER]
            or archive.getinfo(MEMBER).file_size > 8_000_000
        ):
            raise ValueError("master archive")
        rows = archive.read(MEMBER).decode("cp949").splitlines()
    matched = []
    for row in rows:
        if not row.startswith("1|"):
            continue
        kind, code, isin, label, _, _, rank, symbol, underlying = [
            k.strip() for k in row.split("|")
        ]
        if (kind, rank, symbol, underlying) != ("1", "1", "2001", "KOSPI200"):
            continue
        if (
            not re.fullmatch("F [0-9]{6}", label)
            or not re.fullmatch("[A-Z0-9]{6}", code)
            or not re.fullmatch("KR4A01[A-Z0-9]{6}", isin)
        ):
            raise ValueError("contract identity")
        y, m = int(label[2:6]), int(label[6:])
        # KRX second Thursday. A holiday, uncertain session or stale contract requires
        # separate confirmation; never invent an adjusted expiration or use the next leg.
        expiry = date(y, m, 8 + (3 - date(y, m, 1).weekday()) % 7)
        if (
            m not in (3, 6, 9, 12)
            or not 0 <= (expiry - today).days <= 100
            or not is_session(expiry.isoformat())
        ):
            raise ValueError("unconfirmed expiry")
        matched.append({"code": code, "month": label[2:], "expiry": expiry.isoformat()})
    if len(matched) != 1:
        raise ValueError("ambiguous front")
    return matched[0]


def _master(now):
    import httpx
    from app.krx_archive.sessions import xkrx

    cal = xkrx()
    today = now.date()
    if not cal.is_session(today.isoformat()):
        raise ValueError("non-session")
    previous = cal.previous_session(today.isoformat()).date()
    with httpx.stream(
        "GET", MASTER, timeout=3.0, trust_env=False, follow_redirects=False
    ) as response:
        response.raise_for_status()
        stamp = parsedate_to_datetime(response.headers["last-modified"]).astimezone(KST)
        if stamp.date() < previous or stamp > now + MINUTE:
            raise ValueError("master age")
        data = bytearray()
        for part in response.iter_bytes():
            data.extend(part)
            if len(data) > 1_000_000:
                raise ValueError("master size")
    return _parse(data, today, cal.is_session)


def _valid(cache, now):
    if cache.load_failure(now=now):
        raise ValueError("shared backoff")
    token = cache.load_token(now=now)
    if (
        not token
        or not token.access_token
        or token.expires_at <= now + timedelta(minutes=8)
    ):
        raise ValueError("no reusable quote token")
    return token.access_token


def _request_spec(name, front, now):
    if name == FUTURE:
        minute = now - MINUTE
        return (
            "/uapi/domestic-futureoption/v1/quotations/inquire-time-fuopchartprice",
            "FHKIF03020200",
            {
                "FID_COND_MRKT_DIV_CODE": "F",
                "FID_INPUT_ISCD": front["code"],
                "FID_HOUR_CLS_CODE": "60",
                "FID_PW_DATA_INCU_YN": "Y",
                "FID_FAKE_TICK_INCU_YN": "N",
                "FID_INPUT_DATE_1": minute.strftime("%Y%m%d"),
                "FID_INPUT_HOUR_1": minute.strftime("%H%M00"),
            },
        )
    if name == FX:
        return (
            "/uapi/overseas-price/v1/quotations/inquire-time-indexchartprice",
            "FHKST03030200",
            {
                "FID_COND_MRKT_DIV_CODE": "X",
                "FID_INPUT_ISCD": "FX@KRW",
                "FID_HOUR_CLS_CODE": "0",
                "FID_PW_DATA_INCU_YN": "Y",
            },
        )
    raise ValueError("unapproved endpoint")


class Suspend(Exception):
    """Credential or rate failures must also stop the other request."""


def _reader():
    from app.brokers.kis.request_rate_limit import KISRequestRateLimiter
    from app.brokers.kis.token_cache import KISTokenCacheStore
    from app.core.settings import Settings
    from dotenv import dotenv_values

    # observe.local_connection already verified and loaded this immutable service release.
    location = sys.modules[Settings.__module__].__file__
    if location is None:
        raise ValueError("no configuration root")
    root = Path(location).resolve().parents[2]
    expected = Path.home() / ".local/share/kai-trading-core/releases"
    if (
        root.parent.parent.parent != expected
        or root.parts[-2:] != ("apps", "api")
        or not re.fullmatch("[0-9a-f]{40}", root.parent.parent.name)
    ):
        raise ValueError("unexpected configuration root")
    keys = {
        "kis_app_key",
        "kis_app_secret",
        "kis_base_url",
        "kis_use_mock",
        "kis_token_cache_directory",
        "kis_shared_rest_real_interval_seconds",
        "kis_min_request_interval_seconds",
    }
    values = {
        k.lower(): v
        for k, v in dotenv_values(root / ".env", interpolate=False).items()
        if k.lower() in keys and v
    }
    if not {"kis_app_key", "kis_app_secret", "kis_use_mock"} <= values.keys():
        raise ValueError("missing credentials")
    config = Settings.model_validate(values)
    if config.kis_use_mock or config.kis_base_url != ORIGIN:
        raise ValueError("inactive")
    cache = KISTokenCacheStore(
        directory=config.kis_token_cache_directory,
        environment="real",
        app_key=config.kis_app_key,
        app_secret=config.kis_app_secret,
    )
    _valid(cache, datetime.now(UTC))
    limiter = KISRequestRateLimiter(
        directory=config.kis_token_cache_directory,
        environment="real",
        app_key=config.kis_app_key,
        interval_seconds=max(
            config.kis_min_request_interval_seconds,
            config.kis_shared_rest_real_interval_seconds,
        ),
    )

    return _transport(cache, limiter, config)


def _clock():
    return datetime.now(KST)


def _transport(cache, limiter, config):
    import httpx

    def get(name, front, now):
        path, tr, params = _request_spec(name, front, now)
        with httpx.Client(
            trust_env=False, timeout=3.0, follow_redirects=False
        ) as client:
            try:
                current = _clock()
                if not now <= current <= now + timedelta(seconds=30):
                    raise ValueError("late feed")
                token = _valid(cache, current)
                req = client.build_request(
                    "GET",
                    ORIGIN + path,
                    params=params,
                    headers={
                        "authorization": "Bearer " + token,
                        "appkey": config.kis_app_key,
                        "appsecret": config.kis_app_secret,
                        "tr_id": tr,
                        "custtype": "P",
                    },
                )
                limiter.wait(timeout_seconds=0.5)
            except Exception as exc:
                raise Suspend from exc
            response = client.send(req)
            if response.status_code != 200:
                raise Suspend
            try:
                result = response.json()
            except ValueError as exc:
                raise Suspend from exc
            if not isinstance(result, dict) or result.get("rt_cd") != "0":
                raise Suspend
            return result, _clock()

    return get


def _decode(payload, name, front, now, received):
    if payload.get("rt_cd") != "0":
        raise ValueError("quote rejected")
    header = payload["output1"]
    if isinstance(header, list) and len(header) == 1:
        header = header[0]
    if not isinstance(header, dict):
        raise TypeError("ambiguous instrument header")
    if name == FUTURE:
        if (
            not front
            or header.get("futs_shrn_iscd") != front["code"]
            or header.get("hts_kor_isnm", "").strip() != "F " + front["month"]
        ):
            raise ValueError("wrong future")
        meta = {
            "instrument": front["code"],
            "underlying": "KOSPI200",
            "expiry": front["expiry"],
            "source": "KIS-F-1m",
        }
        prefix = "futs_"
    elif name == FX:
        if (
            header.get("stck_shrn_iscd") != "FX@KRW"
            or header.get("hts_kor_isnm", "").strip() != "원/달러(KMB)"
        ):
            raise ValueError("wrong currency")
        meta = {"instrument": "USDKRW", "source": "KIS-X-KMB-1m"}
        prefix = "optn_"
    else:
        raise ValueError("instrument")
    completed = now.replace(second=0, microsecond=0)
    start = completed - MINUTE
    if (
        received < now
        or received - completed > timedelta(seconds=90)
        or start.date() != now.date()
    ):
        raise ValueError("stale")
    bars = [
        row
        for row in payload["output2"]
        if row.get("stck_bsop_date") == start.strftime("%Y%m%d")
        and row.get("stck_cntg_hour") == start.strftime("%H%M00")
    ]
    if len(bars) != 1:
        raise ValueError("missing or conflicting completed minute")
    bar = bars[0]
    fields = [bar[prefix + k] for k in ("oprc", "hgpr", "lwpr", "prpr")]
    if any(type(x) not in (str, float, int) for x in fields):
        raise ValueError("non-numeric price")
    prices = [float(x) for x in fields]
    op, hi, lo, cl = prices
    if not (
        all(math.isfinite(p) and p > 0 for p in prices)
        and lo <= min(op, cl) <= max(op, cl) <= hi
    ):
        raise ValueError("invalid OHLC")
    return {
        **meta,
        "provider_stamp": bar["stck_bsop_date"] + bar["stck_cntg_hour"],
        "source_time": completed.isoformat(),
        "received_at": received.isoformat(),
        "value": cl,
    }


def _collect(now, db):
    db.execute(
        "CREATE TABLE IF NOT EXISTS gate(name TEXT PRIMARY KEY, next_call REAL, state TEXT)"
    )
    db.execute("CREATE TABLE IF NOT EXISTS master(day TEXT PRIMARY KEY, front TEXT)")
    stamp = now.timestamp()

    def hold(name, seconds, state):
        db.execute(
            "INSERT OR REPLACE INTO gate VALUES(?,?,?)", (name, stamp + seconds, state)
        )

    waiting = dict(db.execute("SELECT name,next_call FROM gate"))
    due = [k for k in (FUTURE, FX) if stamp >= waiting.get(k, 0)]
    if not due:
        return {}
    try:
        get = _reader()
    except Exception:  # noqa: BLE001 -- never expose auth/config errors
        for name in due:
            hold(name, COOLDOWN, "unavailable")
        return {}
    result = {}
    for name in due:
        # Record the fail-closed reservation before any I/O; process crashes cannot cause retry loops.
        hold(name, COOLDOWN, "unverified")
        front = None
        try:
            if name == FUTURE:
                day = now.date().isoformat()
                row = db.execute(
                    "SELECT front FROM master WHERE day=?", (day,)
                ).fetchone()
                if row is None:
                    db.execute("INSERT INTO master VALUES(?,NULL)", (day,))
                    front = _master(now)
                    db.execute(
                        "UPDATE master SET front=? WHERE day=?",
                        (json.dumps(front), day),
                    )
                elif row[0]:
                    front = json.loads(row[0])
                else:
                    continue
            payload, receipt = get(name, front, now)
            result[name] = _decode(payload, name, front, now, receipt)
            hold(name, 60, "observed")
        except Suspend:
            for ticker in (FUTURE, FX):
                hold(ticker, COOLDOWN, "shared_backoff")
            break
        except Exception:  # noqa: BLE001 -- persist only bounded non-sensitive failure codes
            hold(name, COOLDOWN, "unavailable")
    return result


def collect_quotes(now, trusted_market_is_fresh, state_directory):
    """Call after validated local KOSPI evidence. Disabled unless explicitly opted in."""
    if trusted_market_is_fresh is not True or os.getenv("KAI_KIS_MARKET_FEED") != "1":
        return {}
    try:
        if not isinstance(now, datetime) or now.utcoffset() is None:
            return {}
        now = now.astimezone(KST)
        if now.weekday() >= 5 or not 541 <= now.hour * 60 + now.minute <= 930:
            return {}
        directory = Path(state_directory)
        info = directory.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            return {}
        path = directory / "market-feed.sqlite3"
        if path.is_symlink() or (
            path.exists()
            and (path.stat().st_mode & 0o077 or path.stat().st_uid != os.getuid())
        ):
            return {}
        fd = os.open(
            directory / "market-feed.lock",
            os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW,
            0o600,
        )
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with closing(
                sqlite3.connect(path, timeout=0.1, isolation_level=None)
            ) as db:
                return _collect(now, db)
        finally:
            os.close(fd)
    except Exception:  # noqa: BLE001 -- optional evidence never interrupts the collector
        return {}
