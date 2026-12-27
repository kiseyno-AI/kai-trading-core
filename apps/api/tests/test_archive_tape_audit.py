from datetime import date, datetime, timedelta
from hashlib import sha256
import json

import pytest

from app.krx_archive import tape_audit
from app.quotes.research_tape import ResearchTape

DAY = date(2026, 12, 18)
AT = datetime.fromisoformat('2026-12-18T10:00:00+09:00')


def record(root, *events):
    writer = ResearchTape(str(root))
    writer.start()
    for event in events:
        writer.offer(dict(symbol='0123A0', observed_at=AT, received_at=AT) | event)
    writer.stop()
    assert writer.stats()['written'] == len(events)
    return root / f'krx-{DAY}.sqlite3'


def test_no_orders_needed_to_distinguish_prints_books_and_rest(tmp_path, capsys):
    trade = dict(source='H0STCNT0', price=101, volume=5, cumulative_volume=20)
    book = dict(source='H0STASP0', bid=100, ask=101, bid_size=20, ask_size=30)
    path = record(tmp_path, trade, dict(trade, volume=0),
                  book, dict(book, symbol='888888', received_at=AT + timedelta(seconds=3, microseconds=1)),
                  dict(book, ask=100), dict(book, bid_size=0),
                  dict(book, source='rest_book', symbol='999999'),
                  dict(book, source='rest', symbol='999999', observed_at=None),
                  dict(source='rest', symbol='999999', price=999))
    original = sha256(path.read_bytes()).digest()
    tape_audit.main(['--day', DAY.isoformat(), '--tape', str(tmp_path)])
    output = capsys.readouterr().out
    report = json.loads(output)
    assert report['sources'] == {'H0STCNT0': 2, 'H0STASP0': 4, 'rest': 2, 'rest_book': 1}
    assert report['prints'] == report['minute_bars'] == 1
    assert report['fresh_books'] == report['fresh_book_symbols'] == report['joint_symbols'] == 1
    assert all(symbol not in output for symbol in ('0123A0', '888888', '999999'))
    assert sha256(path.read_bytes()).digest() == original
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize('suffix', ['-wal', '-shm', '-journal'])
def test_an_unsealed_or_wrong_day_tape_cannot_supply_coverage(tmp_path, suffix):
    path = record(tmp_path, dict(source='rest', price=101))
    sidecar = path.with_name(path.name + suffix)
    sidecar.touch()
    with pytest.raises(ValueError, match='closed tape'):
        tape_audit.audit(tmp_path, DAY)
    sidecar.unlink()
    path.rename(tmp_path / 'krx-2026-12-21.sqlite3')
    with pytest.raises(ValueError, match='wrong receipt session'):
        tape_audit.audit(tmp_path, date(2026, 12, 21))


def test_volume_breaks_across_minutes_are_visible_without_inventing_missing_prints(tmp_path):
    def trade(seconds, total):
        at = AT + timedelta(seconds=seconds)
        return dict(source='H0STCNT0', observed_at=at, received_at=at,
                    price=101, volume=5, cumulative_volume=total)

    # The first minute skips five shares. The following break between
    # minutes skips ten. An empty minute alone need not mean a lost trade.
    record(tmp_path, trade(0, 20), trade(5, 30), trade(60, 45), trade(180, 50))
    report = tape_audit.audit(tmp_path, DAY)
    assert report['exchange_ahead'] == {}
    assert report['prints'] == 4 and report['minute_bars'] == 3
    assert report['gapped_minutes'] == report['cross_minute_breaks'] == 1
    assert report['joint_symbols'] == report['fresh_books'] == 0


def test_only_regular_books_at_most_three_seconds_old_count(tmp_path):
    def quote(at, delay):
        return dict(source='H0STASP0', bid=100, ask=101, bid_size=1, ask_size=1,
                    observed_at=at, received_at=at + timedelta(seconds=delay))

    record(tmp_path, quote(AT, 3), quote(AT, -1), quote(AT.replace(hour=15, minute=20), 0))
    report = tape_audit.audit(tmp_path, DAY)
    assert report['fresh_books'] == 1
    assert report['exchange_ahead'] == {'H0STASP0': 1}
    assert report['joint_symbols'] == report['minute_bars'] == 0


def test_missing_and_redirected_days_do_not_look_like_empty_sessions(tmp_path):
    with pytest.raises(FileNotFoundError):
        tape_audit.audit(tmp_path, DAY)
    record(tmp_path, dict(source='rest', price=101))
    link = tmp_path / 'other'
    link.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError, match='tape directory'):
        tape_audit.audit(link, DAY)


def test_replaced_snapshot_invalidates_results_even_without_sidecars(tmp_path):
    from app.krx_archive.execution_evidence import read_closed_tape

    path = record(tmp_path, dict(source='rest', price=101))
    with pytest.raises(ValueError, match='changed during analysis'):
        with read_closed_tape(path):
            path.rename(tmp_path / 'previous')
            path.touch()
