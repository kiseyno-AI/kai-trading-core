"""The parent supplies a fresh in-memory snapshot. No network or agent work is permitted."""

import io
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta

import pytest

from app.agent_cli.shadow import digest
from app.analytics import event_monitor, short_events
from app.internal import stock_candidates, stock_handoff
from app.krx_archive.access import KST
from tests import test_event_monitor, test_short_reaction, test_stock_candidates
from tests.test_short_thesis import EVENT, responses

observed = test_stock_candidates.observed
clock = test_event_monitor.clock


def snapshot(observed, strategy='short'):
    root, _, page, read, stamp = observed
    watch = json.loads((root / '2027-01-04-watch.json').read_bytes())
    return {
        'strategy': strategy, 'symbol': '005930', 'session': watch['session'], 'watch_digest': watch['digest'],
        'review_digest': watch[strategy][0]['review_digest'], 'mode': 'mock', 'account_scope': 'f' * 24,
        'review_status': 'approved', 'hold': False, **read.return_value,
        'disclosure_started_at': (stamp[0] - timedelta(milliseconds=500)).isoformat(),
        'disclosure_checked_at': stamp[0].isoformat(), 'disclosure_page': page,
    }


@pytest.mark.parametrize(('strategy', 'horizon', 'last'), [('short', 3, '2027-01-06'), ('signal', 20, '2027-01-29')])
def test_sealed_watch_and_current_trusted_snapshot_only_yield_nonexecuting_evidence(
    observed, monkeypatch, capsys, strategy, horizon, last,
):
    root, calls, _, _, _ = observed
    before = {f.name: f.read_bytes() for f in root.iterdir()}
    packet = snapshot(observed, strategy)
    monkeypatch.setattr('sys.stdin', io.TextIOWrapper(io.BytesIO((json.dumps(packet) + '\n').encode())))
    result = stock_handoff.main(['--root', str(root), '--strategy', strategy, '--symbol', '005930', '--ready'])
    ready, body = map(json.loads, capsys.readouterr().out.splitlines())
    assert ready['status'] == 'review_required' and ready['executable'] is False
    assert ready['last_session'] == last and len(ready['sessions']) == horizon
    assert ready['sessions'][0] == '2027-01-04'
    assert ready['corp_code'] == '00000001' and ready['source_day'] == '2026-12-30'
    assert result == 0 and body['status'] == 'candidate' and body['executable'] is False
    assert body['candidate']['last_session'] == last and body['candidate']['horizon_sessions'] == horizon
    assert body['candidate']['expires_at'] == '2027-01-04T10:08:02.500000+09:00'
    assert body['candidate']['quantity'] == 100
    assert body['evidence_digest'] == digest({k: v for k, v in body.items() if k != 'evidence_digest'})
    assert 'lane_cash_krw' not in str(body) and 'report_nm' not in str(body)
    assert not calls and before == {f.name: f.read_bytes() for f in root.iterdir()}


def run_line(observed, monkeypatch, capsys, packet):
    root, calls, _, _, _ = observed
    raw = packet if isinstance(packet, bytes) else (json.dumps(packet) + '\n').encode()
    monkeypatch.setattr('sys.stdin', io.TextIOWrapper(io.BytesIO(raw)))
    result = stock_handoff.main(['--root', str(root), '--strategy', 'short', '--symbol', '005930'])
    captured = capsys.readouterr()
    assert not captured.err and not calls and 'private-fixture' not in captured.out
    assert result == 3
    body = json.loads(captured.out)
    assert body == {'status': 'hold', 'reason': body['reason'], 'executable': False}
    return body['reason']


def test_inspection_reads_verified_evidence_without_history_or_network(observed, monkeypatch, capsys):
    root, calls, _, _, _ = observed
    monkeypatch.setattr(stock_candidates, 'load_stock_bars', lambda **kw: pytest.fail('unexpected DB read'))
    assert stock_handoff.main(['--root', str(root), '--inspect']) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['status'] == 'review_required' and result['executable'] is False and not calls
    assert [r['strategy'] for r in result['items']] == ['short', 'signal']
    assert all(r['executable'] is False and r['review_digest'] and r['watch_digest'] for r in result['items'])


@pytest.fixture
def archived_watch(tmp_path, clock, monkeypatch):
    opening = datetime(2027, 1, 4, 10, tzinfo=KST)
    clock[0] = opening - timedelta(minutes=12)
    monkeypatch.setattr(short_events, 'read_disclosures', lambda archive, day, at: {
        'session': str(day), 'source_day': '2026-12-30', 'cutoff': at.isoformat(),
        'status': 'available', 'skipped': {}, 'symbols': {'005930': [EVENT]},
    })
    assert event_monitor.run(tmp_path)['status'] == 'frozen'
    tape = tmp_path / 'tape'
    tape.mkdir(mode=0o700)
    first = test_short_reaction.tick(1)
    last = test_short_reaction.tick(298, price=10100, cumulative_volume=20)
    book = test_short_reaction.book()
    for event in (first, last, book):
        event['observed_at'] += opening - test_short_reaction.OPEN
        event['received_at'] = event['observed_at']
    test_short_reaction.save(tape, first, last, book)
    clock[0] = opening + timedelta(minutes=8)

    def reply(prompt, *, schema, expected_model, **kwargs):
        role = 'event-summarizer' if 'quote' in schema['properties'] else 'short-event-decider'
        return responses([])(role, prompt, schema), {}, {
            'provider': 'openai', 'model': expected_model.split('/')[1],
            'fingerprint': {'rollout_size': 4000, 'rollout_mtime_ns': 12345},
        }

    with monkeypatch.context() as setup:
        setup.setattr(short_events, 'execute_observed', reply)
        assert event_monitor.run(tmp_path)['watches'] == 1
    return ['--root', str(tmp_path / 'event-monitor'), '--inspect']


def test_verified_inspection_reads_the_same_opening_window_without_rerunning_reviews(
    tmp_path, archived_watch, capsys,
):
    before = {p: p.read_bytes() for p in tmp_path.rglob('*') if p.is_file()}
    assert stock_handoff.main(archived_watch) == 0
    plain = json.loads(capsys.readouterr().out)
    assert 'tape_verified' not in plain
    assert stock_handoff.main([*archived_watch, '--verify-tape']) == 0
    assert json.loads(capsys.readouterr().out) == {**plain, 'tape_verified': True}
    assert before == {p: p.read_bytes() for p in tmp_path.rglob('*') if p.is_file()}


@pytest.mark.parametrize('case', ['missing', 'wrong_day', 'missing_book', 'changed_clock', 'changed_volume'])
def test_unverified_opening_window_holds_even_when_the_sealed_review_is_valid(
    archived_watch, tmp_path, case, capsys,
):
    path = tmp_path / 'tape/krx-2027-01-04.sqlite3'
    if case == 'missing':
        path.unlink()
        path.parent.rmdir()
    elif case == 'wrong_day':
        path.rename(path.with_name('krx-2026-12-30.sqlite3'))
    else:
        with closing(sqlite3.connect(path)) as db:
            if case == 'missing_book':
                db.execute("DELETE FROM observations WHERE source='H0STASP0'")
            elif case == 'changed_clock':
                db.execute("UPDATE observations SET observed_at='2027-01-04T01:04:58+00:00' WHERE source='H0STASP0'")
            else:
                db.execute('UPDATE observations SET volume=11, cumulative_volume=21 WHERE cumulative_volume=20')
            db.commit()
    assert stock_handoff.main(archived_watch) == 0
    capsys.readouterr()
    assert stock_handoff.main([*archived_watch, '--verify-tape']) == 3
    result = json.loads(capsys.readouterr().out)
    assert result['status'] == 'hold' and result['executable'] is False
    assert 'items' not in result and 'tape_verified' not in result
    assert result['held'] == [{'strategy': 'short', 'symbol': '005930', 'reason': 'unverified_review'}]


def test_verifying_tape_is_only_an_inspection_option(tmp_path, capsys):
    with pytest.raises(SystemExit) as exc:
        stock_handoff.main(['--root', str(tmp_path), '--strategy', 'signal', '--symbol', '005930', '--verify-tape'])
    assert exc.value.code == 2
    assert not capsys.readouterr().out


def test_verified_inspection_cannot_publish_after_the_entry_window(archived_watch, clock, monkeypatch, capsys):
    verify = short_events.verified_review

    def delayed(*args, **kwargs):
        review = verify(*args, **kwargs)
        clock[0] = clock[0].replace(minute=15)
        return review

    monkeypatch.setattr(short_events, 'verified_review', delayed)
    assert stock_handoff.main([*archived_watch, '--verify-tape']) == 3
    assert json.loads(capsys.readouterr().out) == {'status': 'hold', 'reason': 'outside_slot', 'executable': False}


def test_one_source_read_keeps_only_the_matching_lane(observed, monkeypatch, capsys):
    archive, calls, _, _, stamp = observed
    root = archive / 'event-monitor'
    root.mkdir(mode=0o700)
    (archive / 'tape').mkdir(mode=0o700)
    for path in archive.glob('*.json'):
        path.rename(root / path.name)
    watch_path = root / '2027-01-04-watch.json'
    watch = json.loads(watch_path.read_bytes())
    review = short_events.verified_review(root, {}, '005930', 'short', stamp[0])
    review['reaction']['observed_volume'] += 1
    watch['short'][0]['review_digest'] = digest(review)
    watch['digest'] = digest({k: v for k, v in watch.items() if k != 'digest'})
    watch_path.write_text(json.dumps(watch))
    reads = []

    def read(tape, session, symbols, now):
        reads.append((tape, session, symbols, now))
        return {'005930': test_stock_candidates.stock_case('signal')['review']['reaction']}

    monkeypatch.setattr(stock_handoff, 'opening_reactions', read)
    args = ['--root', str(root), '--inspect']
    assert stock_handoff.main(args) == 0
    assert len(json.loads(capsys.readouterr().out)['items']) == 2 and not reads
    assert stock_handoff.main([*args, '--verify-tape']) == 0
    result = json.loads(capsys.readouterr().out)
    assert reads == [(archive / 'tape', stamp[0].date(), {'005930'}, stamp[0])] and not calls
    assert result['tape_verified'] is True and [item['strategy'] for item in result['items']] == ['signal']
    assert result['held'] == [{'strategy': 'short', 'symbol': '005930', 'reason': 'unverified_review'}]


@pytest.mark.parametrize(('change', 'reason'), [
    ({'hold': True}, 'review_pending_or_held'),
    ({'hold': 0}, 'review_pending_or_held'),
    ({'review_status': 'pending'}, 'review_pending_or_held'),
    ({'review_digest': '1' * 64}, 'identity_mismatch'),
    ({'watch_digest': '2' * 64}, 'identity_mismatch'),
    ({'session': '2026-12-30'}, 'identity_mismatch'),
    ({'symbol': '000660'}, 'identity_mismatch'),
    ({'mode': 'other'}, 'identity_mismatch'),
    ({'strategy': 'signal'}, 'identity_mismatch'),
    ({'account_scope': 'private-fixture'}, 'identity_mismatch'),
    ({'disclosure_started_at': '2027-01-04T10:07:57+09:00'}, 'amendment_unverified'),
    ({'disclosure_checked_at': '2027-01-04T10:08:01+09:00'}, 'amendment_unverified'),
    ({'executable': True}, 'invalid_snapshot'),
])
def test_rejects_unverified_snapshot_state(observed, monkeypatch, capsys, change, reason):
    assert run_line(observed, monkeypatch, capsys, {**snapshot(observed), **change}) == reason


@pytest.mark.parametrize('case', ['amended', 'incomplete', 'halted', 'stale', 'no_budget', 'missing_hold'])
def test_reject_incomplete_clearance_or_stale_market_state(observed, monkeypatch, capsys, case):
    data = snapshot(observed)
    if case == 'amended':
        data['disclosure_page']['list'][0]['rm'] = '정'
    elif case == 'incomplete':
        data['disclosure_page']['total_page'] = 2
    elif case == 'halted':
        data['book']['halted'] = True
    elif case == 'stale':
        data['book']['observed_at'] = '2027-01-04T10:07:57+09:00'
    elif case == 'no_budget':
        data['limits']['risk_left_krw'] = 0
    else:
        del data['hold']
    assert run_line(observed, monkeypatch, capsys, data) in {
        'amendment_unverified', 'invalid_book', 'insufficient_budget', 'review_pending_or_held',
    }


@pytest.mark.parametrize('raw', [b'', b'bad private-fixture\n', b'{"hold": true, "hold": false}\n',
                                 b'x' * (320 << 10) + b'\n'], ids=['empty', 'malformed', 'duplicate', 'oversize'])
def test_no_echo_on_invalid_input(observed, monkeypatch, capsys, raw):
    assert run_line(observed, monkeypatch, capsys, raw) == 'invalid_snapshot'


@pytest.mark.parametrize('case', ['09:08', '10:15', 'closed', 'exposed', 'history', 'watch_change', 'slow'])
def test_pre_and_post_verification_hold_conditions(observed, monkeypatch, capsys, case):
    root, _, _, _, stamp = observed
    data = snapshot(observed)
    if case == '09:08':
        stamp[0] -= timedelta(hours=1)
    elif case == '10:15':
        stamp[0] += timedelta(minutes=7)
    elif case == 'closed':
        stamp[0] -= timedelta(days=1)
    elif case == 'exposed':
        root.chmod(0o755)
    elif case == 'history':
        monkeypatch.setattr(stock_candidates, 'load_stock_bars', lambda **kw: [])
    elif case == 'watch_change':
        load = stock_candidates.load_stock_bars

        def replace(**kwargs):
            (root / '2027-01-04-watch.json').write_text('{}')
            return load(**kwargs)

        monkeypatch.setattr(stock_candidates, 'load_stock_bars', replace)
    else:
        build = stock_handoff.event_intents.build_stock_intent

        def slow(**kwargs):
            result = build(**kwargs)
            stamp[0] += timedelta(seconds=3)
            return result

        monkeypatch.setattr(stock_handoff.event_intents, 'build_stock_intent', slow)
    assert run_line(observed, monkeypatch, capsys, data) == {
        '09:08': 'outside_slot', '10:15': 'outside_slot', 'closed': 'closed',
        'exposed': 'unverified_watch', 'history': 'history_unavailable',
        'watch_change': 'changed_evidence', 'slow': 'expired_evidence',
    }[case]


def test_inspection_omits_lane_when_its_review_is_unverified(observed, monkeypatch, capsys):
    root, _, _, _, _ = observed
    verify = stock_handoff.short_events.verified_review

    def review(root, panel, code, strategy, now, **kwargs):
        if strategy == 'short':
            raise ValueError('private-fixture')
        return verify(root, panel, code, strategy, now, **kwargs)

    monkeypatch.setattr(stock_handoff.short_events, 'verified_review', review)
    assert stock_handoff.main(['--root', str(root), '--inspect']) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['held'] == [{'strategy': 'short', 'symbol': '005930', 'reason': 'unverified_review'}]
    assert [r['strategy'] for r in result['items']] == ['signal']


def test_child_does_not_echo_private_database_errors(observed, monkeypatch, capsys):
    def failing(**kwargs):
        raise RuntimeError('private-fixture')

    monkeypatch.setattr(stock_candidates, 'load_stock_bars', failing)
    assert run_line(observed, monkeypatch, capsys, snapshot(observed)) == 'history_unavailable'


def test_rejects_trailing_conflicting_snapshot(observed, monkeypatch, capsys):
    body = json.dumps(snapshot(observed)).encode()
    assert run_line(observed, monkeypatch, capsys, body + b'\n{"hold":true}\n') == 'invalid_snapshot'


@pytest.mark.parametrize('hold', [False, True])
def test_live_label_binds_evidence_only_and_final_line_decides(observed, monkeypatch, capsys, hold):
    root, calls, _, _, _ = observed
    data = {**snapshot(observed), 'mode': 'live', 'hold': hold}
    monkeypatch.setattr('sys.stdin', io.TextIOWrapper(io.BytesIO((json.dumps(data) + '\n').encode())))
    code = stock_handoff.main(['--root', str(root), '--strategy', 'short', '--symbol', '005930', '--ready'])
    ready, result = map(json.loads, capsys.readouterr().out.splitlines())
    assert not calls and ready['status'] == 'review_required'
    assert result['executable'] is False and ready['executable'] is False
    if hold:
        assert code == 3 and result['status'] == 'hold' and 'candidate' not in result
    else:
        assert result['mode'] == 'live' and result['candidate']['executable'] is False
        assert code == 0 and result['status'] == 'candidate'
        assert result['request_digest'] != digest({**data, 'mode': 'mock'})


def test_inspection_stops_before_jan4_delayed_open(observed, capsys):
    root, calls, _, _, stamp = observed
    stamp[0] -= timedelta(hours=1)
    assert stock_handoff.main(['--root', str(root), '--inspect']) == 3
    body = json.loads(capsys.readouterr().out)
    assert body == {'status': 'hold', 'reason': 'outside_slot', 'executable': False}
    assert not calls
