import json
import sqlite3
from contextlib import closing
from datetime import date, timedelta

import pytest

from app.krx_archive.validation import main


def snapshots(root, *, mismatch=False):
    with closing(sqlite3.connect(root / 'bars.sqlite3')) as db, \
            closing(sqlite3.connect(root / 'flow.sqlite3')) as flow:
        for conn in (db, flow):
            conn.execute('CREATE TABLE archive_metadata(snapshot TEXT)')
            conn.execute('INSERT INTO archive_metadata VALUES(?)', ('other' if conn == flow and mismatch else 'core',))
        db.execute('CREATE TABLE bars(symbol,day,open,close,volume,captured_at,usable,PRIMARY KEY(symbol,day))')
        flow.execute('CREATE TABLE flow_investors(symbol,market_date,source,investor,net_volume,available_date,captured_at)')
        for i in range(7):
            code = str(i).zfill(6)
            for day in range(3):
                session = date(2026, 11, 2) + timedelta(days=day)
                if day == 2 and i == 4:  # price winner disappears after entry
                    continue
                op = 100 if day != 2 else 105 if i == 0 else 95
                captured = '2026-11-04' if i == 5 else str(session)
                db.execute('INSERT INTO bars VALUES(?,?,?,?,?,?,?)', (
                    code, str(session), op, 100 + i, 100, captured + ' 18:00:00+09', 1,
                ))
            flow.execute('INSERT INTO flow_investors VALUES(?,?,?,?,?,?,?)', (
                code, '2026-11-02', 'pykrx', '외국인', 100 if i >= 5 else 5 - i,
                '2026-11-04' if i == 6 else '2026-11-03', '2026-11-02 20:00:00+09',
            ))
        db.commit()
        flow.commit()


def test_validation_selects_before_seeing_future_gaps_and_checks_known_at(tmp_path, capsys):
    snapshots(tmp_path)
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    main(['--archive', str(tmp_path)])
    report = json.loads(capsys.readouterr().out)
    assert report['sessions'] == 1 and report['status'] == 'insufficient_history'
    assert report['eligible'] == 5
    assert report['excluded']['not_available'] == 2
    assert report['models']['price']['missing_exit'] == 1
    assert report['models']['price']['known'] == 0
    assert report['models']['flow']['up'] == 1
    assert report['models']['blend']['selected'] == 1
    assert before == {p.name: p.read_bytes() for p in tmp_path.iterdir()}


def test_validation_refuses_mismatched_backup_and_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        main(['--archive', str(tmp_path)])
    assert not list(tmp_path.iterdir())
    snapshots(tmp_path, mismatch=True)
    with pytest.raises(ValueError, match='snapshot'):
        main(['--archive', str(tmp_path)])


def test_missing_entry_cannot_be_replaced_by_a_later_price(tmp_path, capsys):
    snapshots(tmp_path)
    with closing(sqlite3.connect(tmp_path / 'bars.sqlite3')) as bars:
        bars.execute("DELETE FROM bars WHERE symbol='000000' AND day='2026-11-03'")
        bars.commit()
    main(['--archive', str(tmp_path)])
    report = json.loads(capsys.readouterr().out)
    flow = report['models']['flow']
    assert flow['missing_entry'] == 1 and flow['up_share'] is None
    assert report['by_entry_month']['2026-11']['models']['flow'] == flow


def test_missing_publication_or_late_capture_can_leave_no_common_sample(tmp_path, capsys):
    snapshots(tmp_path)
    with closing(sqlite3.connect(tmp_path / 'flow.sqlite3')) as flow:
        flow.execute("UPDATE flow_investors SET captured_at='2026-11-02 15:00:00+00' WHERE symbol='000000'")
        flow.execute("UPDATE flow_investors SET available_date=NULL WHERE symbol='000001'")
        flow.commit()
    main(['--archive', str(tmp_path)])
    report = json.loads(capsys.readouterr().out)
    assert report['sessions'] == 0 and report['models']['blend']['up_share'] is None
    assert report['excluded']['not_available'] == 4
    assert report['excluded']['thin_sessions'] == 1


def test_preliminary_investor_totals_do_not_enter_the_directional_comparison(tmp_path, capsys):
    snapshots(tmp_path)
    with closing(sqlite3.connect(tmp_path / 'flow.sqlite3')) as db:
        db.execute("UPDATE flow_investors SET captured_at='2026-11-02 19:59:59+09'")
        db.commit()
    main(['--archive', str(tmp_path)])
    assert json.loads(capsys.readouterr().out)['eligible'] == 0
