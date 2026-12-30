"""Once per sealed watch, yield advisory candidates and lane-specific exclusions."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from pathlib import Path

import httpx

from app.agent_cli.runner import strict_json
from app.agent_cli.shadow import digest
from app.analytics import event_receipts, short_events
from app.analytics.event_intents import (
    HISTORY_SESSIONS,
    _observation,
    build_stock_intent,
    load_stock_bars,
)
from app.analytics.preopen_news import originals
from app.core.settings import settings
from app.krx_archive import access
from app.krx_archive.execution_evidence import MAX_BOOK_AGE
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.text_documents import _read
from app.krx_archive.times import source_time

_DART = 'https://opendart.fss.or.kr/api'


class _ProviderRefused(RuntimeError):
    """No further queries this pass when the provider refuses access or reports a limit."""


def _blocked(reason, strategy=None, symbol=None):
    return {'status': 'blocked', 'strategy': strategy, 'symbol': symbol, 'quantity': 0,
            'executable': False, 'reason': reason}


async def _disclosures(corp, day, session):
    """One bounded official list read, without redirects or logging the credential-bearing URL."""
    if not settings.dart_api_key or settings.dart_base_url.rstrip('/') != _DART:
        raise ValueError('missing disclosure access')
    request = httpx.Request('GET', _DART + '/list.json', params={
        'crtfc_key': settings.dart_api_key, 'corp_code': corp, 'bgn_de': day, 'end_de': session,
        'last_reprt_at': 'N', 'page_no': '1', 'page_count': '100',
    }, headers={'Accept-Encoding': 'identity'})
    # HTTPX's high-level client can emit the full request URL at INFO.
    async with httpx.AsyncHTTPTransport(retries=0, trust_env=False) as transport:
        response = await transport.handle_async_request(request)
        try:
            if response.status_code in (401, 403, 429):
                raise _ProviderRefused
            if response.status_code != 200 or response.headers.get('content-encoding', 'identity') != 'identity':
                raise ValueError('disclosure source unavailable')
            data = bytearray()
            async for part in response.aiter_bytes():
                data.extend(part)
                if len(data) > 256 << 10:
                    raise ValueError('unexpected disclosure size')
            return strict_json(bytes(data))
        finally:
            await response.aclose()


async def _unchanged(event, symbol, day, session):
    page = await _disclosures(event['corp_code'], day, session)
    return unchanged_page(page, event, symbol, day, session)


def unchanged_page(page, event, symbol, day, session):
    if page.get('status') in ('010', '011', '012', '020', '800', '901'):
        raise _ProviderRefused
    original = {'corp_code': event['corp_code'], 'receipt_no': event['receipt_no'], 'report_name': event['title']}
    if str(page.get('total_page')) != '1' or any(not isinstance(r.get('rm'), str) for r in page['list']):
        return False
    match = event_receipts._match(page, original, day, session)
    return match is not None and match['stock_code'] == symbol


def _sealed(root, session, opening):
    _private(root)
    panel = short_events._frozen(root / f'{session}-panel.json', session, opening)
    watch = strict_json(_read(root / f'{session}-watch.json', 256 << 10))
    if (not panel.get('coverage') or watch['session'] != str(session) or watch['advisory_only'] is not True
            or watch['panel_digest'] != digest(panel)
            or watch['digest'] != digest({k: v for k, v in watch.items() if k != 'digest'})):
        raise ValueError('unverified watch')
    eligible = originals(panel)
    lanes: dict[str, list[tuple[str, str]]] = {}
    for strategy in ('short', 'signal'):
        for row in watch[strategy]:
            code = row['symbol']
            if code not in eligible or any(k == strategy for k, _ in lanes.get(code, [])):
                raise ValueError('ambiguous watch')
            lanes.setdefault(code, []).append((strategy, row['status']))
    return panel, watch, eligible, lanes


async def collect_stock_intents(
    root: Path, *, snapshot: Callable[..., Awaitable[dict]],
) -> AsyncIterator[dict]:
    """Consume once at watch completion. Obtain the latest book and limits immediately before each yield."""
    now = access.now()
    session = now.date()
    cal = xkrx()
    if not cal.is_session(str(session)):
        yield _blocked('closed')
        return
    opening = cal.session_open(str(session)).to_pydatetime()
    deadline = opening + timedelta(minutes=15)
    if not opening + timedelta(minutes=6) <= now < deadline:
        yield _blocked('outside_slot')
        return
    try:
        panel, watch, eligible, lanes = _sealed(root, session, opening)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError):
        yield _blocked('unverified_watch')
        return
    day = cal.previous_session(str(session)).date().strftime('%Y%m%d')
    queried = refused = False
    for code, entries in lanes.items():
        verified = {}
        for strategy, status in entries:
            if status != ('up_watch' if strategy == 'short' else 'relative_watch'):
                yield _blocked('no_observed_long_view', strategy, code)
                continue
            try:
                stamp = access.now()
                review = short_events.verified_review(
                    root, panel, code, strategy, stamp, with_news=bool(panel['news'].get(code)),
                )
                _observation(watch, review, strategy, code, stamp)
                verified[strategy] = review
            except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError, ArithmeticError):
                yield _blocked('unverified_observation', strategy, code)
        if not verified:
            continue
        if refused:
            for strategy in verified:
                yield _blocked('amendment_provider_refused', strategy, code)
            continue
        try:
            bars = await asyncio.to_thread(load_stock_bars, root=root, symbol=code, cutoff=source_time(panel['cutoff']))
            if len(bars) != HISTORY_SESSIONS:
                raise ValueError('incomplete history')
        except Exception:  # noqa: BLE001 - never forward database errors
            for strategy in verified:
                yield _blocked('history_unavailable', strategy, code)
            continue
        if queried:
            await asyncio.sleep(1)
        started = access.now()
        if started >= deadline:
            for strategy in verified:
                yield _blocked('outside_slot', strategy, code)
            continue
        queried = True
        try:
            async with asyncio.timeout(MAX_BOOK_AGE.total_seconds()):
                clear = await _unchanged(eligible[code], code, day, session.strftime('%Y%m%d'))
            checked = access.now()
            reason = None if clear else 'amendment_or_unverified_original'
        except _ProviderRefused:
            refused = True
            reason = 'amendment_provider_refused'
        except Exception:  # noqa: BLE001 - provider errors can contain credentials
            reason = 'amendment_check_unavailable'
        for strategy, review in verified.items():
            if reason:
                yield _blocked(reason, strategy, code)
                continue
            try:
                expires = min(deadline, started + MAX_BOOK_AGE)
                remaining = (expires - access.now()).total_seconds()
                if remaining <= 0:
                    yield _blocked('stale_amendment_check', strategy, code)
                    continue
                async with asyncio.timeout(remaining):
                    state = await snapshot(strategy=strategy, symbol=code)
                stamp = access.now()
                item = build_stock_intent(
                    watch=watch, review=review, strategy=strategy, symbol=code, now=stamp,
                    bars=bars, book=state['book'], limits=state['limits'], amended=False,
                )
                if not started <= checked <= stamp < expires:
                    item = _blocked('stale_amendment_check', strategy, code)
                elif item['status'] == 'candidate':
                    item['amendment_checked_at'] = checked.isoformat()
                    item['expires_at'] = min(expires, source_time(item['expires_at'])).astimezone(access.KST).isoformat()
                    if access.now() >= source_time(item['expires_at']):
                        item = _blocked('expired_evidence', strategy, code)
            except Exception:  # noqa: BLE001 - the callback may include private account errors
                item = _blocked('snapshot_unavailable', strategy, code)
            yield item
