"""Read a sealed KRX watch in a trusted, local child process. No orders or approvals."""

import argparse
import json
import logging
import re
import sys
from datetime import timedelta
from pathlib import Path

from app.agent_cli.runner import strict_json
from app.agent_cli.shadow import digest
from app.analytics import event_intents, short_events
from app.analytics.short_reaction import opening_reactions
from app.internal import stock_candidates
from app.krx_archive import access
from app.krx_archive.execution_evidence import MAX_BOOK_AGE
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.times import source_time

_IDENTITY = ('session', 'strategy', 'symbol', 'watch_digest', 'review_digest')
_FIELDS = {*_IDENTITY, 'mode', 'account_scope', 'hold', 'review_status', 'limits', 'book',
           'disclosure_started_at', 'disclosure_checked_at', 'disclosure_page'}
_MAX_BYTES = 320 << 10


def _hold(reason):
    return {'status': 'hold', 'reason': reason, 'executable': False}


def _emit(body):
    print(json.dumps(body, allow_nan=False, sort_keys=True), flush=True)


def _verified(root, panel, watch, symbol, strategy, now, *, reactions=None):
    review = short_events.verified_review(
        root, panel, symbol, strategy, now, with_news=bool(panel['news'].get(symbol)),
    )
    if reactions is not None:
        raw = reactions[symbol]
        if raw['status'] != 'observed' or digest(raw) != digest(review['reaction']):
            raise ValueError('unverified opening reaction')
    row = event_intents._observation(watch, review, strategy, symbol, now)
    sessions = [str(d.date()) for d in xkrx().sessions_in_range(panel['session'], row['last_session'])]
    source = str(xkrx().previous_session(panel['session']).date())
    if len(sessions) != row['horizon_sessions'] or source != panel['source_day']:
        raise ValueError('inconsistent calendar')
    return {
        'session': panel['session'], 'source_day': source, 'strategy': strategy, 'symbol': symbol,
        'watch_digest': watch['digest'], 'review_digest': row['review_digest'],
        'horizon_sessions': row['horizon_sessions'], 'last_session': row['last_session'], 'sessions': sessions,
        'corp_code': panel['symbols'][symbol][0]['corp_code'], 'status': 'review_required', 'executable': False,
    }


def _tape_reactions(root, session, lanes, now):
    tape = root.parent / 'tape'
    try:
        _private(root.parent)
        _private(tape)
        if root.resolve() != root:
            return {}
        # Use only archived prints and depth. The monitor can also use a supplemental quote.
        return opening_reactions(tape, session, set(lanes), now) or {}
    except (OSError, ValueError):
        return {}


def _inspect(root, panel, watch, lanes, *, reactions=None):
    rows, held = [], []
    for symbol, entries in lanes.items():
        for strategy, status in entries:
            if status not in ('up_watch', 'relative_watch'):
                continue
            try:
                rows.append(_verified(root, panel, watch, symbol, strategy, access.now(), reactions=reactions))
            except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, ArithmeticError):
                held.append({'symbol': symbol, 'strategy': strategy, 'reason': 'unverified_review'})
    if not rows:
        return {**_hold('no_verified_long_view'), 'held': held}
    return {'status': 'review_required', 'executable': False, 'items': rows, 'held': held}


def _candidate(root, ready, event, bars, request):
    if request.get('review_status') != 'approved' or request.get('hold') is not False:
        return _hold('review_pending_or_held')
    if request.keys() != _FIELDS:
        return _hold('invalid_snapshot')
    # Bind the caller's environment to the evidence. No mode selects a broker or enables execution.
    if (any(request.get(k) != ready[k] for k in _IDENTITY)
            or request.get('mode') not in ('mock', 'paper', 'live')
            or not re.fullmatch('[a-f0-9]{24}', request.get('account_scope', ''))):
        return _hold('identity_mismatch')
    strategy, symbol = ready['strategy'], ready['symbol']
    # The watch could have changed while the parent retrieved its inputs.
    now = access.now()
    try:
        watch, review = event_intents.load_stock_evidence(root, strategy=strategy, symbol=symbol, now=now)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, ArithmeticError):
        return _hold('changed_evidence')
    if watch['digest'] != ready['watch_digest'] or digest(review) != ready['review_digest']:
        return _hold('changed_evidence')
    started = source_time(request['disclosure_started_at'])
    checked = source_time(request['disclosure_checked_at'])
    if (not source_time(watch['completed_at']) <= started <= checked <= now < started + MAX_BOOK_AGE
            or not stock_candidates.unchanged_page(
                request['disclosure_page'], event, symbol,
                ready['source_day'].replace('-', ''), ready['session'].replace('-', ''),
            )):
        return _hold('amendment_unverified')
    item = event_intents.build_stock_intent(
        strategy=strategy, symbol=symbol, watch=watch, review=review, now=now,
        bars=bars, book=request['book'], limits=request['limits'], amended=False,
    )
    if item['status'] != 'candidate':
        return _hold(item['reason'])
    expiry = min(started + MAX_BOOK_AGE, source_time(item['expires_at']))
    item.update(expires_at=expiry.isoformat(), amendment_checked_at=checked.isoformat())
    packet = {
        'status': 'candidate', 'executable': False, 'mode': request['mode'], 'account_scope': request['account_scope'],
        'candidate': item, 'sessions': ready['sessions'], 'request_digest': digest(request), 'bars_digest': digest(bars),
    }
    packet['evidence_digest'] = digest(packet)
    if not now <= access.now() < expiry:
        return _hold('expired_evidence')
    return packet


def _run(args):
    now = access.now()
    session = now.date()
    if not xkrx().is_session(str(session)):
        return _hold('closed')
    opening = xkrx().session_open(str(session)).to_pydatetime()
    if not timedelta(minutes=6) <= now - opening < timedelta(minutes=15):
        return _hold('outside_slot')
    reason = 'unverified_watch'
    try:
        root = args.root
        panel, watch, originals, lanes = stock_candidates._sealed(root, session, opening)
        if args.inspect:
            reactions = _tape_reactions(root, session, lanes, now) if args.verify_tape else None
            result = _inspect(root, panel, watch, lanes, reactions=reactions)
            if args.verify_tape and result['status'] == 'review_required':
                if not now <= access.now() < opening + timedelta(minutes=15):
                    return _hold('outside_slot')
                result['tape_verified'] = True
            return result
        if args.symbol not in originals:
            return _hold('missing_original')
        ready = _verified(root, panel, watch, args.symbol, args.strategy, now)
        reason = 'history_unavailable'
        bars = stock_candidates.load_stock_bars(root=root, symbol=args.symbol, cutoff=source_time(panel['cutoff']))
        if len(bars) != event_intents.HISTORY_SESSIONS:
            return _hold(reason)
        if not now <= access.now() < opening + timedelta(minutes=15):
            return _hold('outside_slot')
        if args.ready:
            _emit(ready)
        reason = 'invalid_snapshot'
        raw = sys.stdin.buffer.read(_MAX_BYTES + 1)
        if not raw.endswith(b'\n') or raw.count(b'\n') != 1 or len(raw) > _MAX_BYTES:
            return _hold(reason)
        return _candidate(root, ready, originals[args.symbol], bars, strict_json(raw))
    except Exception:  # noqa: BLE001 - the subprocess must not expose private files, query details or credentials
        return _hold(reason)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--inspect', action='store_true')
    parser.add_argument('--verify-tape', action='store_true')
    parser.add_argument('--symbol')
    parser.add_argument('--strategy', choices=('short', 'signal'))
    parser.add_argument('--ready', action='store_true')
    args = parser.parse_args(argv)
    if args.inspect and (args.ready or args.symbol or args.strategy):
        parser.error('inspection accepts only --root and optional --verify-tape')
    if args.verify_tape and not args.inspect:
        parser.error('--verify-tape requires --inspect')
    if not args.inspect and not (args.symbol and args.strategy):
        parser.error('expected --symbol and --strategy')
    try:
        body = _run(args)
    except Exception:  # noqa: BLE001 - invalid market calendar or clock
        body = _hold('session_unverified')
    _emit(body)
    return 0 if body['status'] != 'hold' else 3


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    raise SystemExit(main())
