"""Exercise the report through a private archive, without a provider or live model."""

import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta

import pytest

from app.agent_cli.shadow import digest
from app.analytics import event_monitor, event_outcomes, short_events
from app.analytics.signal_fundamentals import read_fundamentals
from app.krx_archive.access import KST
from tests import test_event_monitor, test_short_reaction
from tests.test_short_thesis import EVENT
from tests.test_signal_fundamentals import _filings

clock = test_event_monitor.clock
ENTRY = datetime(2027, 1, 4, 10, 8, tzinfo=KST)
EXIT = datetime(2027, 1, 6, 15, 19, tzinfo=KST)
SIGNAL_EXIT = EXIT.replace(day=29)


@pytest.fixture
def archived_watch(tmp_path, clock, monkeypatch, request):
    clock[0] = ENTRY - timedelta(minutes=20)
    _filings(tmp_path, {'code': '11014', 'month': '09', 'ytd': '50', 'prior_ytd': '40'})
    monkeypatch.setattr(short_events, 'read_fundamentals', read_fundamentals)
    event = dict(EVENT, corp_code='00126380', receipt_no='20261230000001')
    monkeypatch.setattr(short_events, 'read_disclosures', lambda archive, day, at: {
        'session': str(day), 'source_day': '2026-12-30', 'cutoff': at.isoformat(),
        'status': 'available', 'skipped': {}, 'symbols': {'005930': [event]},
    })
    assert event_monitor.run(tmp_path)['status'] == 'frozen'
    tape = tmp_path / 'tape'
    tape.mkdir(mode=0o700)
    events = [test_short_reaction.tick(1, price=getattr(request, 'param', 10000)),
              test_short_reaction.tick(298, price=10100, cumulative_volume=20),
              test_short_reaction.book()]
    for item in events:
        item['observed_at'] += ENTRY - timedelta(minutes=8) - test_short_reaction.OPEN
        item['received_at'] = item['observed_at']
    test_short_reaction.save(tape, *events)
    clock[0] = ENTRY

    def reply(prompt, *, schema, expected_model, **kwargs):
        props = schema['properties']
        answer = {k: v['enum'][0] for k, v in props.items() if 'enum' in v}
        if 'quote' in props:
            answer.update(quote='계약금액은 최근 매출액의 일부입니다.', qualification='Unknown margin')
        else:
            answer.update(thesis='Increased revenue', countercase='Lower margin')
        return answer, {}, {'provider': 'openai', 'model': expected_model.split('/')[1],
                            'fingerprint': {'rollout_size': 4000, 'rollout_mtime_ns': 12345}}

    with monkeypatch.context() as setup:
        setup.setattr(short_events, 'execute_observed', reply)
        assert event_monitor.run(tmp_path)['watches'] == 2


def test_receipt_only_and_abstentions_have_no_return_or_tape_requirement(tmp_path, archived_watch, capsys):
    path = tmp_path / 'event-monitor/2027-01-04-watch.json'
    watch = json.loads(path.read_bytes())
    watch.pop('digest')
    watch['short'] = [{'symbol': '005930', 'status': 'abstain'}]
    watch['signal'] = [{'symbol': '005930', 'status': 'observation_only'}]
    path.write_text(json.dumps(dict(watch, digest=digest(watch))))
    (tmp_path / 'tape').rename(tmp_path / 'unavailable')

    event_outcomes.main(['--archive', str(tmp_path)])
    report = json.loads(capsys.readouterr().out)
    assert report['executable'] is False and report['measure'] == 'hypothetical_horizon'
    assert report['sessions'] == ['2027-01-04']
    assert report['short']['watches'] == {'abstain': 1}
    assert report['signal']['watches'] == {'observation_only': 1}
    for lane in ('short', 'signal'):
        assert report[lane]['matured'] == report[lane]['pending'] == 0
        assert report[lane]['mean_net_pct'] is None
        assert report[lane]['missing_evidence'] == {}


def depth(root, at, bid, ask, symbol='005930', **changes):
    trade = test_short_reaction.tick(0, observed_at=at, received_at=at, symbol=symbol, price=bid,
                                     cumulative_volume=int(at.timestamp()))
    book = test_short_reaction.book(symbol=symbol, observed_at=at, received_at=at, bid=bid, ask=ask)
    test_short_reaction.save(root / 'tape', trade, dict(book, **changes))


def test_horizon_uses_only_subsequent_depth_on_the_inclusive_third_session(tmp_path, archived_watch):
    depth(tmp_path, ENTRY - timedelta(seconds=1), 10080, 10090)
    depth(tmp_path, ENTRY + timedelta(seconds=1), 10090, 10100)
    depth(tmp_path, EXIT, 11110, 11120)
    before = {p: p.read_bytes() for p in tmp_path.rglob('*') if p.is_file()}
    pending = event_outcomes.evaluate(tmp_path, as_of=EXIT - timedelta(seconds=1))['short']
    assert pending['pending'] == 1 and pending['mean_net_pct'] is None
    result = event_outcomes.evaluate(tmp_path, as_of=EXIT + timedelta(minutes=1))['short']
    assert result['matured'] == 1 and result['pending'] == 0
    assert result['mean_gross_pct'] == pytest.approx(10)
    assert result['mean_net_pct'] == pytest.approx(9.44364683537)
    assert before == {p: p.read_bytes() for p in tmp_path.rglob('*') if p.is_file()}


def test_signal_benchmark_needs_both_matching_windows(tmp_path, archived_watch):
    depth(tmp_path, ENTRY, 10090, 10100)
    depth(tmp_path, SIGNAL_EXIT, 9090, 9100)
    depth(tmp_path, ENTRY, 49995, 50000, '069500')
    as_of = SIGNAL_EXIT + timedelta(minutes=1)
    result = event_outcomes.evaluate(tmp_path, as_of=as_of)['signal']
    assert result['matured'] == 1 and result['mean_net_pct'] < -10
    assert result['benchmark']['matched'] == 0 and result['benchmark']['mean_gross_excess_pp'] is None
    depth(tmp_path, SIGNAL_EXIT, 45005, 45010, '069500')
    benchmark = event_outcomes.evaluate(tmp_path, as_of=as_of)['signal']['benchmark']
    assert benchmark['symbol'] == '069500' and benchmark['matched'] == 1
    assert benchmark['mean_gross_excess_pp'] == pytest.approx(-0.01)


@pytest.mark.parametrize('damaged_bid,matched', [(45005, 0), (45010, 1)])
def test_bad_benchmark_clock_only_blocks_its_first_depth(tmp_path, archived_watch, damaged_bid, matched):
    depth(tmp_path, ENTRY, 10090, 10100)
    depth(tmp_path, ENTRY, 49995, 50000, '069500')
    depth(tmp_path, SIGNAL_EXIT, 45005, 45010, '069500')
    depth(tmp_path, SIGNAL_EXIT + timedelta(seconds=1), 45010, 45015, '069500')
    depth(tmp_path, SIGNAL_EXIT + timedelta(seconds=2), 9090, 9100)
    with closing(sqlite3.connect(tmp_path / 'tape/krx-2027-01-29.sqlite3')) as db:
        db.execute("UPDATE observations SET observed_at = 'broken' WHERE bid = ?", (damaged_bid,))
        db.commit()
    result = event_outcomes.evaluate(tmp_path, as_of=SIGNAL_EXIT + timedelta(minutes=1))['signal']
    assert result['matured'] == 1
    assert result['benchmark']['matched'] == matched


@pytest.mark.parametrize('problem', ['stale', 'missing_depth', 'no_exit', 'unsealed', 'no_proof', 'changed_open'])
def test_invalid_evidence_never_creates_a_return(tmp_path, archived_watch, problem):
    changes = {
        'missing_depth': {'ask_size': 0},
        'stale': {'observed_at': ENTRY - timedelta(seconds=2)},
    }
    depth(tmp_path, ENTRY + timedelta(seconds=1), 10090, 10100, **changes.get(problem, {}))
    if problem != 'no_exit':
        depth(tmp_path, EXIT, 11000, 11010)
    if problem == 'unsealed':
        (tmp_path / 'tape/krx-2027-01-04.sqlite3-wal').touch()
    if problem == 'no_proof':
        (tmp_path / 'event-monitor/2027-01-04-005930-review.reserved').unlink()
    if problem == 'changed_open':
        at = ENTRY - timedelta(minutes=3, seconds=1)
        depth(tmp_path, at, 10090, 10100)
    result = event_outcomes.evaluate(tmp_path, as_of=EXIT + timedelta(minutes=1))['short']
    assert result['matured'] == result['pending'] == 0 and result['mean_net_pct'] is None
    reason = {'no_exit': 'exit_book', 'no_proof': 'review_or_opening_tape', 'changed_open': 'review_or_opening_tape'}
    assert result['missing_evidence'] == {reason.get(problem, 'entry_book'): 1}


def test_no_chasing_a_dearer_ask_or_substituting_a_later_one(tmp_path, archived_watch):
    depth(tmp_path, ENTRY, 10110, 10120)
    depth(tmp_path, ENTRY + timedelta(seconds=1), 10090, 10100)
    depth(tmp_path, EXIT, 11000, 11010)
    result = event_outcomes.evaluate(tmp_path, as_of=EXIT + timedelta(minutes=1))['short']
    assert result['outside_entry_limits'] == 1 and result['mean_net_pct'] is None


@pytest.mark.parametrize('archived_watch', [10010], indirect=True)
@pytest.mark.parametrize('bid,matured', [(10060, 0), (10070, 1)])
def test_short_bid_must_clear_the_rounded_half_move(tmp_path, archived_watch, bid, matured):
    # From 10010 to 10100 the half move is 10055, rounded up to 10060.
    depth(tmp_path, ENTRY, bid, 10100)
    depth(tmp_path, ENTRY + timedelta(seconds=1), 10090, 10100)
    depth(tmp_path, EXIT, 11110, 11120)
    result = event_outcomes.evaluate(tmp_path, as_of=EXIT + timedelta(minutes=1))['short']
    assert result['matured'] == matured
    assert result['outside_entry_limits'] == 1 - matured


def test_damaged_watch_does_not_erase_coverage_of_valid_files(tmp_path, archived_watch):
    bad = tmp_path / 'event-monitor/2027-01-05-watch.json'
    bad.write_text('unverified')
    report = event_outcomes.evaluate(tmp_path, as_of=EXIT)
    assert report['invalid_watch_files'] == 1
    assert report['sessions'] == ['2027-01-04']
    assert report['short']['watches'] == {'up_watch': 1}


def test_missing_print_volume_cannot_establish_an_active_book(tmp_path, archived_watch):
    bad_tick = test_short_reaction.tick(0, observed_at=ENTRY, received_at=ENTRY, volume=0, cumulative_volume=30)
    book = test_short_reaction.book(observed_at=ENTRY, received_at=ENTRY, bid=10090, ask=10100)
    test_short_reaction.save(tmp_path / 'tape', bad_tick, book)
    depth(tmp_path, EXIT, 11000, 11010)
    result = event_outcomes.evaluate(tmp_path, as_of=EXIT + timedelta(minutes=1))['short']
    assert result['missing_evidence'] == {'entry_book': 1}
    assert result['mean_net_pct'] is None


@pytest.mark.parametrize('trade_offset,book_offset,eligible', [
    (-1, 1, False), (0, 1, False), (1, 0, False), (1, 1, True),
])
def test_only_a_newer_trade_can_clear_a_halt_before_depth(
    tmp_path, archived_watch, trade_offset, book_offset, eligible,
):
    seen = ENTRY + timedelta(seconds=1)
    halt = test_short_reaction.tick(0, observed_at=ENTRY, received_at=ENTRY, halted=True)
    trade = test_short_reaction.tick(0, observed_at=ENTRY + timedelta(seconds=trade_offset), received_at=seen,
                                     cumulative_volume=30)
    book = test_short_reaction.book(observed_at=ENTRY + timedelta(seconds=book_offset), received_at=seen,
                                    bid=10090, ask=10100)
    test_short_reaction.save(tmp_path / 'tape', halt, trade, book)
    depth(tmp_path, ENTRY + timedelta(seconds=2), 10080, 10090)
    depth(tmp_path, EXIT, 11110, 11120)
    result = event_outcomes.evaluate(tmp_path, as_of=EXIT + timedelta(minutes=1))['short']
    if eligible:
        assert result['mean_gross_pct'] == pytest.approx(10)
    else:
        assert result['missing_evidence'] == {'entry_book': 1}
        assert result['matured'] == 0


def test_entry_window_is_not_a_verified_pending_exit(tmp_path, archived_watch):
    report = event_outcomes.evaluate(tmp_path, as_of=ENTRY)
    assert report['short']['awaiting_entry_window'] == 1
    assert report['short']['pending'] == report['short']['matured'] == 0


def test_absent_opening_symbol_is_missing_evidence(tmp_path, archived_watch, monkeypatch):
    depth(tmp_path, ENTRY, 10090, 10100)
    monkeypatch.setattr(event_outcomes, 'opening_reactions', lambda *args: {})
    result = event_outcomes.evaluate(tmp_path, as_of=EXIT)['short']
    assert result['missing_evidence'] == {'review_or_opening_tape': 1}


def test_writer_normalizes_receipt_zone_and_enforces_half_open_seconds(tmp_path, archived_watch):
    from datetime import UTC

    before = ENTRY - timedelta(microseconds=1)
    after = ENTRY + timedelta(microseconds=1)
    depth(tmp_path, before, 10080, 10090)
    depth(tmp_path, after, 10090, 10100)
    tape = tmp_path / 'tape'
    with event_outcomes.read_closed_tape(tape / 'krx-2027-01-04.sqlite3') as db:
        assert db.execute('SELECT MAX(received_at) FROM observations').fetchone()[0] == after.astimezone(UTC).isoformat()
    assert not event_outcomes._books(tape, {'005930'}, ENTRY, after)
    assert event_outcomes._books(tape, {'005930'}, ENTRY, after + timedelta(microseconds=1)) == {
        '005930': (10090, 10100),
    }
