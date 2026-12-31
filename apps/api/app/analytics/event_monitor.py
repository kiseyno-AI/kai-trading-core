"""Current-session event observations, always separate from executable plans."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

from app.agent_cli.runner import strict_json
from app.agent_cli.shadow import digest, publish
from app.analytics import event_receipts
from app.analytics import short_events as events
from app.analytics.preopen_news import originals
from app.internal.exact_repair_manifest import checkpoint_file_lock
from app.krx_archive import access
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.text_documents import _read


def _candidate(root, archive, panel, reactions, deadline, strategy, symbol):
    paired = bool(panel['news'].get(symbol))
    for news in ([False, True] if paired else [False]):
        stamp = access.now()
        if not deadline - timedelta(minutes=9) <= stamp < deadline:
            return {'status': 'window_closed'}
        outcome = events._review(root, archive, panel, symbol, stamp, deadline, strategy, news,
                                 reactions=reactions)
        if outcome['status'] == 'abstain':
            if news or not paired or outcome['calls'] != 2:
                return {'status': 'abstain'}
        elif outcome['status'] not in ('hypothesis', 'already_attempted'):
            return {'status': outcome['status']}
        review = events.verified_review(root, panel, symbol, strategy, access.now(), with_news=news)
        if review['reaction'] != reactions[symbol]:
            return {'status': 'evidence_changed'}
        result = review['result']
        if result['status'] != 'hypothesis' and (news or not paired):
            return {'status': 'abstain'}

    # Positive relative performance can coexist with an absolute loss.
    direction = result.get('direction') or result['relative_direction']
    status = {'higher': 'up_watch', 'outperform': 'relative_watch'}.get(direction, 'no_long_view')
    quality = result['evidence_quality']
    if quality != 'observed':
        status = 'observation_only'
    horizon = result['horizon_sessions']
    return {
        'status': status, 'direction': direction, 'with_news': paired, 'evidence_quality': quality,
        'horizon_sessions': horizon, 'last_session': str(xkrx().session_offset(panel['session'], horizon - 1).date()),
        'available_at': review['completed_at'], 'review_digest': digest(review),
        **{k: result[k] for k in ('benchmark', 'invalidation', 'invalidate_at_bps') if k in result},
    }


def _observe(root, archive, panel, opening):
    session = opening.astimezone(access.KST).date()
    path = root / f'{session}-watch.json'
    if path.exists():
        saved = strict_json(_read(path, 256 << 10))
        if (saved.get('session') != str(session) or saved.get('advisory_only') is not True
                or saved.get('panel_digest') != digest(panel)
                or saved.get('digest') != digest({k: v for k, v in saved.items() if k != 'digest'})):
            raise ValueError('inconsistent watch record')
        return {'status': 'already_observed'}
    deadline = opening + timedelta(minutes=15)
    reactions = events._reactions(archive, root, session, panel, access.now())
    eligible = originals(panel)

    def lane(strategy):
        rows = []
        for code in eligible:
            if strategy == 'signal' and code not in panel['fundamentals']:
                continue
            try:
                row = _candidate(root, archive, panel, reactions, deadline, strategy, code)
            except Exception:  # noqa: BLE001 - isolate each issuer and keep sensitive errors out of the ledger
                row = {'status': 'unverified'}
            rows.append({'symbol': code, **row})
        return rows

    with ThreadPoolExecutor(max_workers=2) as workers:
        short, signal = workers.map(lane, ('short', 'signal'))
    record = {
        'session': str(session), 'advisory_only': True, 'panel_digest': digest(panel),
        'completed_at': access.now().isoformat(), 'short': short, 'signal': signal,
    }
    count = sum(r['status'] in ('up_watch', 'relative_watch') for r in short + signal)
    publish(path, dict(record, digest=digest(record)))
    return {'status': 'observed', 'short': len(short), 'signal': len(signal), 'watches': count,
            'unverified': sum(r['status'] == 'unverified' for r in short + signal)}


def run(archive: Path) -> dict:
    now = access.now()
    session = now.date()
    if not xkrx().is_session(str(session)):
        return {'status': 'closed'}
    opening = xkrx().session_open(str(session)).to_pydatetime()
    minute = (now - opening) // timedelta(minutes=1)
    if not (-45 <= minute < 0 or 5 <= minute < 15):
        return {'status': 'outside_slot'}
    _private(archive)
    if archive.resolve() != archive:
        raise ValueError('expected physical archive')
    root = archive / 'event-monitor'
    root.mkdir(mode=0o700, exist_ok=True)
    _private(root)
    with checkpoint_file_lock(root / 'morning') as acquired:
        if not acquired:
            return {'status': 'running'}
        if minute < -30:
            return event_receipts.prepare(archive / 'event-receipts', archive, session)
        if minute < -20:
            return events.run('prepare-news', root, archive, session)
        if minute < 0:
            return events.run('freeze', root, archive, session, context=True)
        path = root / f'{session}-panel.json'
        if not path.exists():
            return {'status': 'no_precommit'}
        panel = events._frozen(path, session, opening)
        if not panel.get('coverage') or not originals(panel):
            return {'status': 'no_eligible_documents'}
        if minute == 5:
            return events.run('sample', root, archive, session)
        return _observe(root, archive, panel, opening)
