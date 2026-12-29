"""Optional private search supplement for the independent pre-open cohort."""

from __future__ import annotations

import asyncio
import re
from datetime import timedelta

from app.agent_cli.runner import strict_json
from app.agent_cli.shadow import digest, publish
from app.analytics.naver_evidence import _LAG, _append, _evidence, safe_news
from app.analytics.short_disclosures import verified_issuer
from app.external_news.provider import NAVER_NEWS_BASE_URL, NaverNewsSearchProvider
from app.krx_archive import access
from app.krx_archive.text_documents import _read
from app.krx_archive.times import source_time


def originals(panel):
    return {
        s: panel['symbols'][s][0]
        for s in panel['sample']
        if len(panel['symbols'][s]) == 1
        and verified_issuer(panel['symbols'][s][0])
        and panel['symbols'][s][0]['basis'] == 'document'
        and not panel['symbols'][s][0]['correction']
    }


async def prepare(root, panel, opening, stored):
    """Never change the roster, query the whole market or write into the production news store."""
    provider = NaverNewsSearchProvider()
    if not provider.status().enabled or provider.base_url != NAVER_NEWS_BASE_URL:
        return {'status': 'provider_unavailable'}
    missing = [
        (code, event)
        for code, event in originals(panel).items()
        if code not in stored and re.fullmatch(r'[가-힣A-Za-z0-9 .&()-]{2,60}', event.get('issuer') or '')
    ]
    if not missing:
        return {'status': 'no_missing_targets'}
    path = root / (panel['session'] + '-search.json')
    try:
        publish(path.with_suffix('.reserved'), {'cutoff': panel['cutoff']})
    except FileExistsError:
        return {'status': 'already_attempted'}
    collected = {}
    start = source_time(panel['cutoff'])
    deadline = opening - timedelta(minutes=10)
    status = 'completed'
    attempts = 0
    for code, event in missing[:10]:
        if attempts:
            await asyncio.sleep(1)
        now = access.now()
        if not start <= now < deadline:
            status = 'expired'
            break
        issuer = event['issuer']
        attempts += 1
        try:
            async with asyncio.timeout(min(12, (deadline - now).total_seconds())):
                items = await provider.search_news(query=issuer, display=10)
        except (TimeoutError, RuntimeError, ValueError, TypeError, OverflowError):
            status = 'provider_error'
            break
        seen = access.now()
        if not now <= seen < deadline:
            status = 'expired'
            break
        articles: list[dict] = []
        for item in items[:10]:
            if item.published_at is None or item.published_at > seen:
                continue
            row = _evidence(
                code, issuer, item.title, item.description or '', item.published_at, seen + _LAG, opening
            )
            if row:
                _append(articles, row)
        if articles:
            collected[code] = {'event_digest': digest(event), 'items': articles}
    record = {'session': panel['session'], 'observed_at': access.now().isoformat(), 'results': collected}
    publish(path, {'record': record, 'digest': digest(record)})
    return {'status': status, 'queries': attempts, 'captured': len(collected)}


def prepared(root, panel):
    path = root / (panel['session'] + '-search.json')
    if not path.exists():
        return {}
    saved = strict_json(_read(path, 256 << 10))
    record = saved['record']
    if record['session'] != panel['session'] or saved['digest'] != digest(record):
        raise ValueError('inconsistent search record')
    cutoff = source_time(panel['cutoff'])
    if source_time(record['observed_at']) >= cutoff:
        return {}
    matched = {}
    for code, event in originals(panel).items():
        row = record['results'].get(code)
        if row and row['event_digest'] == digest(event):
            items = safe_news(row['items'], code, cutoff)
            if items and all(r['issuer'] == event['issuer'] for r in items):
                matched[code] = items
    return matched
