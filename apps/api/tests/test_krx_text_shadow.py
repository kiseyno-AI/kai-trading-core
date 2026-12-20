from datetime import date, datetime, timedelta

from app.krx_archive.text_panel import KST
from app.krx_archive.text_shadow import research_packet


def test_research_observations_cannot_create_scores_or_buy_authority():
    day = date(2026, 12, 21)
    at = datetime(2026, 12, 21, 8, tzinfo=KST)
    def row(delta, code='000001'):
        stamp = (at + timedelta(seconds=delta)).isoformat()
        return {'symbol': code, 'title': '가상산업 담보권 실행', 'published_at': stamp, 'available_at': stamp,
                    'url_hash': code, 'id': int(code)}
    p = research_packet(day, at, [row(-1), row(0, '000002'), row(1, '000003')], [], None,
                        dict.fromkeys(('000001', '000002', '000003'), '가상산업'))
    assert p['mode'] == 'paper_only'
    assert p['signals'] == [] and p['gpr'] is None
    assert p['roles']['short-term-decider']['000001']['events'] == ['collateral_execution']
    assert '000002' not in p['roles']['signal-decider']
    assert '000003' not in p['roles']['short-term-decider']
    assert 'title' not in str(p) and 'order' not in str(p)


def test_no_live_or_off_hours_reads(tmp_path, monkeypatch):
    from app.krx_archive import text_shadow as shadow
    path = tmp_path.resolve()
    path.chmod(0o700)
    current = datetime(2026, 12, 21, 9, tzinfo=KST)
    monkeypatch.setattr(shadow.access, 'now', lambda: current)
    assert shadow.run(path, path / 'missing', online=True) == 'outside_window'
    current = current.replace(hour=4)
    assert shadow.run(path, path / 'missing', online=True) == 'busy'
    assert not (path / 'capture').exists()


def test_pending_capture_then_single_atomic_paper_export(tmp_path, monkeypatch):
    import json

    from app.krx_archive import text_shadow as shadow
    path = tmp_path.resolve()
    path.chmod(0o700)
    current = datetime(2026, 12, 21, 3, tzinfo=KST)
    live = path / 'live'
    monkeypatch.setattr(shadow.access, 'now', lambda: current)
    monkeypatch.setattr(shadow, 'idle_snapshot', lambda p: {'active': False})
    monkeypatch.setattr(shadow, 'export_packet', lambda *a: {'mode': 'paper_only'})
    (path / '2026-12-21.capture.json').write_text(json.dumps({'finished': current.isoformat()}))
    assert shadow.run(path, live) == 'pending_release'
    current += timedelta(minutes=30)
    assert shadow.run(path, live) == 'published'
    assert shadow.run(path, live) == 'unchanged'
    assert json.loads((path / '2026-12-21.paper.json').read_text()) == {'mode': 'paper_only'}


def test_stale_global_or_future_publication_has_no_value():
    for day in ['2026-10-01', '2026-12-22']:
        stamp = datetime(2026, 12, 21, 5, tzinfo=KST)
        gpr = {'rows': [{'day': day}], 'observed_at': (stamp - timedelta(days=1)).isoformat()}
        assert research_packet(stamp.date(), stamp, [], [], gpr, {})['gpr'] is None


def test_only_revision_available_at_cutoff_in_export(tmp_path):
    import json
    import sqlite3

    from app.krx_archive.text_shadow import export_packet
    from app.krx_archive.text_snapshot import _SCHEMA
    path = tmp_path / 'capture'
    path.mkdir()
    (tmp_path / 'names.json').write_text(json.dumps({'day': '2026-12-18', 'symbols': {'123456': '가상산업'}}))
    db = sqlite3.connect(path / 'news.sqlite3')
    db.execute(_SCHEMA)
    db.execute('CREATE INDEX news_available ON news(kind, available_at)')
    column = 'kind,id,symbol,title,url_hash,published_at,available_at,observed_at,version'
    at = datetime(2026, 12, 21, 5, tzinfo=KST)
    for version, title in [(1, '가상산업 담보권 실행'), (2, '가상산업 담보권 실행 사실무근')]:
        known = (at + timedelta(hours=version)).isoformat(timespec='microseconds')
        db.execute(f'INSERT INTO news ({column}) VALUES (?,?,?,?,?,?,?,?,?)',
                   ('stock', 3, '123456', title, 'hash', at.isoformat(), known, known, version))
    db.commit()
    db.close()
    def visible(minutes):
        packet = export_packet(tmp_path, at.date(), at + timedelta(minutes=minutes))
        return '123456' in packet['roles']['signal-decider']
    assert not visible(60)
    assert visible(61)
    assert visible(120)
    assert not visible(121)


def test_finish_pending_export_only_after_capture_window(tmp_path, monkeypatch):
    import json

    from app.krx_archive import text_shadow as shadow

    path = tmp_path.resolve()
    path.chmod(0o700)
    now = datetime(2026, 12, 21, 6, 15, tzinfo=KST)
    monkeypatch.setattr(shadow.access, 'now', lambda: now)
    monkeypatch.setattr(shadow, 'idle_snapshot', lambda p: {'active': False})
    monkeypatch.setattr(shadow, 'export_packet', lambda *a: {'mode': 'paper_only'})
    assert shadow.run(path, path / 'live') == 'outside_window'
    receipt = {'finished': (now - timedelta(minutes=16)).isoformat()}
    (path / '2026-12-21.capture.json').write_text(json.dumps(receipt))
    assert shadow.run(path, path / 'live') == 'published'


def test_short_company_name_is_not_a_substring_of_another_company():
    from app.krx_archive.text_shadow import mentions

    assert not mentions('한국', '한국산업 주식담보 실행')
    assert mentions('엔켐', '[속보] 엔켐, 채무불이행')
    assert mentions('삼성전자', '삼성전자와 계약 체결')
