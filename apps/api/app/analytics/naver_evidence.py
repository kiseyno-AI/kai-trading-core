"""Bounded point-in-time search excerpts for the independent research prompts."""

import re
from datetime import UTC, datetime, timedelta
from html import unescape
from unicodedata import normalize

from sqlalchemy import text
from sqlalchemy.engine import Connection

from app.external_news.provider import NAVER_NEWS_PROVIDER
from app.internal.exact_repair_manifest import canonical_json_sha256
from app.krx_archive.text_events import normalize_title
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

_LAG = timedelta(seconds=90)
_WINDOW = timedelta(days=3)
_LINK = re.compile(r'(?:(?:[a-z]{2,20}:)?//|(?:https?|ftp|mailto|javascript|data):|www\.|[\w.-]{1,200}\.[a-z]{2,}\b)\S*', re.IGNORECASE)


def valid_window(published: datetime, available: datetime, cutoff: datetime) -> bool:
    """The release time must already include the conservative observation lag."""
    return all(isinstance(t, datetime) and t.utcoffset() is not None for t in (published, available, cutoff)) and (
        cutoff - _WINDOW <= published and published + _LAG <= available < cutoff
    )


def _clean(value: str, limit: int) -> str:
    if len(value) > 4096:
        return ''
    # Nested entity escapes and truncation must not change meaning on replay.
    for _ in range(4):
        plain = normalize('NFKC', unescape(value))
        plain = re.sub(r'<[^<>]*>|[<>]', '', plain)
        plain = ''.join(c if c.isprintable() else ' ' for c in plain)
        cleaned = ' '.join(_LINK.sub(' ', plain).split())[:limit].rstrip()
        if cleaned == value:
            return cleaned
        value = cleaned
    return ''


def _attributed(issuer: str, title: str) -> bool:
    # Avoid prefix collisions such as 삼성전자 vs 삼성전자서비스, or SK vs SK하이닉스.
    suffix = r'(?:는|은|이|가|을|를|의|도|와|과|에서|에)?' if len(issuer) > 2 else ''
    return (len(normalize_title(issuer)) >= 2 and bool(re.search('[가-힣]', title))
            and bool(re.search(r'(?<!\w)' + re.escape(issuer) + suffix + r'(?!\w)', title, re.IGNORECASE)))


def _evidence(symbol, issuer, title, description, published, available, cutoff):
    if not valid_window(published, available, cutoff):
        return None
    issuer, full = _clean(issuer, 255), _clean(title, 4096)
    title = _clean(full, 150)
    if not _attributed(issuer, full) or not _attributed(issuer, title):
        return None
    row = {
        'symbol': symbol, 'issuer': issuer, 'provider': NAVER_NEWS_PROVIDER,
        'title': title, 'description': _clean(description, 300),
        'published_at': published.astimezone(UTC).isoformat(),
        'available_at': available.astimezone(UTC).isoformat(),
    }
    return {**row, 'evidence_id': canonical_json_sha256(row)}


def _append(rows: list[dict], row: dict) -> None:
    title, excerpt = normalize_title(row['title']), normalize_title(row['description'])
    if len(rows) < 3 and not any(
        title == normalize_title(old['title'])
        or (len(excerpt) >= 30 and excerpt == normalize_title(old['description']))
        for old in rows
    ):
        rows.append(row)


def safe_news(rows: list[dict], symbol: str, cutoff: datetime) -> list[dict]:
    """Rebuild the frozen allowlist. The digest binds content, not provider authenticity."""
    result: list[dict] = []
    if not isinstance(rows, list) or not isinstance(symbol, str) or not KRX_SHORT_CODE_PATTERN.fullmatch(symbol):
        return []
    for row in rows:
        if not isinstance(row, dict) or not all(isinstance(v, str) for v in row.values()):
            continue
        try:
            item = _evidence(symbol, row['issuer'], row['title'], row['description'],
                             datetime.fromisoformat(row['published_at']), datetime.fromisoformat(row['available_at']),
                             cutoff)
        except (KeyError, ValueError, OverflowError):
            continue
        if item and item == row:
            _append(result, item)
            if len(result) == 3:
                break
    return result


def read_news(db: Connection, symbols: set[str], cutoff: datetime) -> dict[str, list[dict]]:
    """Use only associations and mutable row versions known at the caller's cutoff."""
    if (not 1 <= len(symbols) <= 30 or cutoff.utcoffset() is None
            or not all(isinstance(s, str) and KRX_SHORT_CODE_PATTERN.fullmatch(s) for s in symbols)):
        return {}
    query = text("""
        SELECT s.symbol, s.name_ko, left(e.title, 4097) AS title, left(e.description, 4097) AS description,
               e.published_at,
               greatest(e.collected_at, e.created_at, e.updated_at, a.associated_at, s.updated_at) AS seen
        FROM symbols s
        CROSS JOIN LATERAL (
            SELECT external_news_item_id, associated_at FROM external_news_item_symbols
            WHERE symbol_id = s.id AND associated_at >= :since AND associated_at < :before
            ORDER BY associated_at DESC, external_news_item_id DESC LIMIT 256
        ) a
        JOIN external_news_items e ON e.id = a.external_news_item_id
        WHERE s.symbol = ANY(:symbols) AND s.created_at <= s.updated_at AND s.updated_at < :before
          AND e.provider = :provider AND e.published_at >= :since AND e.published_at <= e.collected_at
          AND e.collected_at < :before AND e.created_at <= e.updated_at AND e.updated_at < :before
        ORDER BY s.symbol, e.published_at DESC, e.id
    """)
    params = {'symbols': sorted(symbols), 'provider': NAVER_NEWS_PROVIDER,
              'since': cutoff - _WINDOW, 'before': cutoff - _LAG}
    result: dict[str, list[dict]] = {}
    for row in db.execute(query, params):
        if len(result.get(row.symbol, [])) == 3:
            continue
        item = _evidence(row.symbol, row.name_ko, row.title, row.description or '',
                         row.published_at, row.seen + _LAG, cutoff)
        if item:
            _append(result.setdefault(row.symbol, []), item)
    return result
