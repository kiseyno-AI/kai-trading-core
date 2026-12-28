import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest

from app.analytics.short_reaction import opening_reactions
from app.quotes.research_tape import ResearchTape

OPEN = datetime(2026, 12, 21, tzinfo=UTC)
END = OPEN + timedelta(minutes=5)
DAY = OPEN.date()
CODE = '005930'


def tick(seconds, **changes):
    at = OPEN + timedelta(seconds=seconds)
    return dict({
        'source': 'H0STCNT0', 'symbol': CODE, 'observed_at': at, 'received_at': at,
        'price': 10000, 'volume': 10, 'cumulative_volume': 10, 'halted': False,
    }, **changes)


def book(**changes):
    depth = {'source': 'H0STASP0', 'bid': 9990, 'ask': 10010, 'ask_size': 2, 'bid_size': 1}
    return tick(299, **(depth | changes))


def save(root, *events):
    tape = ResearchTape(str(root))
    tape.start()
    for event in events:
        tape.offer(event)
    tape.stop()
    assert tape.stats()['write_errors'] == 0


def test_opening_reaction_uses_only_observed_session_prints_and_fresh_depth(tmp_path):
    save(tmp_path, tick(298, price=10100, cumulative_volume=30), tick(1),
         tick(120, cumulative_volume=20), book())
    result = opening_reactions(tmp_path, DAY, {CODE, '000660'}, END)
    assert json.loads(json.dumps(result)) == result
    observed = result[CODE]
    assert observed['status'] == 'observed'
    assert (observed['return_bps'], observed['spread_bps']) == (100, 20)
    assert (observed['observed_volume'], observed['print_count']) == (30, 3)
    assert observed['first_at'] == '2026-12-21T00:00:01+00:00'
    assert observed['last_at'] == '2026-12-21T00:04:58+00:00'
    assert result['000660']['status'] == 'incomplete'


def test_active_wal_reads_only_committed_rows_and_frozen_clocks(tmp_path):
    save(tmp_path, tick(1), tick(297, price=10100, cumulative_volume=20), book(),
         tick(299, price=20000, received_at=END, cumulative_volume=30),
         tick(300, price=21000, received_at=END - timedelta(seconds=1), cumulative_volume=40))
    with closing(sqlite3.connect(tmp_path / f'krx-{DAY}.sqlite3')) as writer:
        writer.execute('pragma journal_mode=wal')
        writer.execute('update observations set price=10200 where cumulative_volume=20')
        writer.commit()
        writer.execute('update observations set price=10300 where cumulative_volume=20')
        assert opening_reactions(tmp_path, DAY, {CODE}, END - timedelta(microseconds=1))[CODE]['status'] == 'pending'
        for cutoff in (END, END + timedelta(days=1)):
            row = opening_reactions(tmp_path, DAY, {CODE}, cutoff)[CODE]
            assert (row['return_bps'], row['observed_volume']) == (200, 20)


def test_missing_tape_or_unusable_wal_never_creates_files(tmp_path):
    assert opening_reactions(tmp_path, DAY, {CODE}, END)[CODE]['reason'] == 'missing_tape'
    assert not list(tmp_path.iterdir())
    path = tmp_path / f'krx-{DAY}.sqlite3'
    path.touch()
    path.with_name(path.name + '-wal').touch()
    assert opening_reactions(tmp_path, DAY, {CODE}, END)[CODE]['reason'] == 'invalid_tape'
    assert len(list(tmp_path.iterdir())) == 2


@pytest.mark.parametrize('opening, closing, depth, reason', [
    (tick(1), tick(299, cumulative_volume=21), book(), 'volume_gap'),
    (tick(1), tick(299, cumulative_volume=20, halted=True), book(), 'halted_or_invalid'),
    (tick(1), tick(299, cumulative_volume=20, halted=None), book(), 'halted_or_invalid'),
    (tick(60), tick(299, cumulative_volume=20), book(), 'incomplete_window'),
    (tick(1), tick(239, cumulative_volume=20), book(), 'incomplete_window'),
    (tick(1), tick(299, cumulative_volume=20, source='rest'), book(), 'incomplete_window'),
    (tick(1), tick(299, cumulative_volume=20), book(ask_size=0), 'missing_book'),
    (tick(1), tick(299, cumulative_volume=20), book(source='rest_book'), 'missing_book'),
    (tick(1), tick(299, cumulative_volume=20), book(bid=10010), 'missing_book'),
    (tick(1), tick(299, cumulative_volume=20), book(ask=10011), 'missing_book'),
    (tick(1), tick(299, cumulative_volume=20), book(ask=None, auction_price=12340), 'missing_book'),
    (tick(1), tick(299, cumulative_volume=20), book(observed_at=END - timedelta(seconds=4)), 'missing_book'),
])
def test_bad_windows_never_imply_an_observed_return(tmp_path, opening, closing, depth, reason):
    save(tmp_path, opening, closing, depth)
    row = opening_reactions(tmp_path, DAY, {CODE}, END)[CODE]
    assert row['status'] == 'incomplete' and row['reason'] == reason
    assert row['return_bps'] is row['spread_bps'] is None


def test_naive_cutoff_is_an_error(tmp_path):
    with pytest.raises(ValueError):
        opening_reactions(tmp_path, DAY, {CODE}, END.replace(tzinfo=None))


def test_invalid_trade_data_is_isolated_by_symbol(tmp_path):
    save(tmp_path, tick(1), tick(298, cumulative_volume=20), book(),
         tick(1, symbol='000660'), tick(299, symbol='000660', cumulative_volume=20), book(symbol='000660'))
    with closing(sqlite3.connect(tmp_path / f'krx-{DAY}.sqlite3')) as writer:
        writer.execute("UPDATE observations SET observed_at=NULL WHERE symbol='000660' AND source='H0STCNT0'")
        writer.commit()
    result = opening_reactions(tmp_path, DAY, {CODE, '000660'}, END)
    assert result['000660']['status'] == 'incomplete'
    assert result[CODE]['return_bps'] == 0


def test_missing_book_keeps_only_descriptive_print_evidence(tmp_path):
    save(tmp_path, tick(1), tick(293, price=9960, cumulative_volume=20))
    row = opening_reactions(tmp_path, DAY, {CODE}, END)[CODE]
    assert row['reason'] == 'missing_book' and row['status'] == 'incomplete'
    assert row['return_bps'] is row['spread_bps'] is None
    assert row['observed_print_return_bps'] == -40
    assert row['observed_volume'] == 20


def test_deferred_year_open_does_not_use_nine_am_prints(tmp_path):
    at = datetime(2026, 1, 2, 1, tzinfo=UTC)  # 10:00 KST
    events = [tick(-3600, cumulative_volume=1), tick(1), tick(299, cumulative_volume=20), book()]
    for event in events:
        event['observed_at'] += at - OPEN
        event['received_at'] += at - OPEN
    save(tmp_path, *events)
    assert opening_reactions(tmp_path, at.date(), {CODE}, at)[CODE]['status'] == 'pending'
    row = opening_reactions(tmp_path, at.date(), {CODE}, at + timedelta(minutes=5))[CODE]
    assert row['status'] == 'observed'
    assert row['first_at'] == '2026-01-02T01:00:01+00:00'
    assert row['print_count'] == 2


@pytest.mark.parametrize('halted, reason', [(True, 'halted_or_invalid'), (False, 'invalid_clock')])
def test_late_exchange_evidence_cannot_be_supplemented_as_a_missing_window(tmp_path, halted, reason):
    save(tmp_path, tick(1), tick(290, cumulative_volume=20, halted=halted, received_at=END - timedelta(seconds=2)))
    row = opening_reactions(tmp_path, DAY, {CODE}, END)[CODE]
    assert row['reason'] == reason
