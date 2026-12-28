import json
import sqlite3
from datetime import datetime, timedelta
from hashlib import sha256

import pytest

from app.krx_archive import text_documents as docs
from app.krx_archive.text_panel import KST
from app.krx_archive.text_shadow import export_packet
from app.krx_archive.text_snapshot import _CURRENT, _SCHEMA

AT = datetime(2026, 12, 21, 4, tzinfo=KST)
HASH = sha256(b'provider_url').hexdigest()


def news_root(tmp_path):
    root = tmp_path / 'text-shadow'
    (root / 'capture').mkdir(parents=True)
    (root / 'incoming').mkdir()
    (root / 'names.json').write_text(json.dumps({'day': '2026-12-18', 'symbols': {'123456': '가상산업'}}))
    db = sqlite3.connect(root / 'capture/news.sqlite3')
    db.execute(_SCHEMA)
    db.execute(_CURRENT)
    stamp = (AT - timedelta(hours=1)).isoformat(timespec='microseconds')
    db.execute('INSERT INTO news (kind,id,symbol,title,url_hash,published_at,available_at,observed_at,version) '
               'VALUES (?,?,?,?,?,?,?,?,?)', ('stock', 7, '123456', '가상산업 공급계약 체결', HASH, stamp, stamp, stamp, 1))
    db.commit()
    db.close()
    return root


def incoming(root, *rows):
    path = root / 'incoming/2026-12-21.jsonl'
    path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
    path.chmod(0o600)
    return path


def article(**extra):
    return dict({'article_id': 7, 'url_hash': HASH, 'source': 'test_license', 'licensed': True,
                 'released_at': (AT - timedelta(days=1)).isoformat(), 'body': '가상산업 공급계약 체결 ' * 12}, **extra)


def test_optional_bodies_are_verified_deduplicated_and_never_backdated(tmp_path, monkeypatch):
    root = news_root(tmp_path)
    monkeypatch.setattr(docs.access, 'now', lambda: AT)
    assert docs.capture_bodies(root, AT.date())['status'] == 'not_configured'
    incoming(root, article(), article(), article(article_id=3), article(licensed=False),
             article(url_hash='0'*64), article(released_at=(AT + timedelta(hours=1)).isoformat()))
    result = docs.capture_bodies(root, AT.date())
    assert result == {'status': 'partial', 'stored': 1, 'rejected': 4}
    assert docs.capture_bodies(root, AT.date()) == result
    assert export_packet(root, AT.date(), AT)['documents']['news'] == []
    packet = export_packet(root, AT.date(), AT + timedelta(minutes=5))
    assert len(packet['documents']['news']) == 1
    row = packet['documents']['news'][0]
    assert row['article_id'] == 7 and row['known_at'] >= AT.isoformat()
    assert 'body' not in str(packet) and '가상산업' not in str(packet)
    assert packet['signals'] == []


def test_disallow_public_or_ambiguous_body_input(tmp_path, monkeypatch):
    root = news_root(tmp_path)
    monkeypatch.setattr(docs.access, 'now', lambda: AT)
    path = incoming(root, article(), article(body='수정 기사' * 20))
    path.chmod(0o644)
    with pytest.raises(ValueError):
        docs.capture_bodies(root, AT.date())
    path.chmod(0o600)
    assert docs.capture_bodies(root, AT.date())['stored'] == 0


def test_research_filing_respects_receipt_hash_and_local_observation(tmp_path):
    root = news_root(tmp_path)
    directory = tmp_path / 'daily/2026-12-18/material-20261218000001'
    directory.mkdir(parents=True)
    target = directory / 'document.json'
    target.write_text(json.dumps(dict(receipt_no='20261218000001', corp_code='00001234',
        displayed_minute_kst='2026-12-18T15:00+09:00', kind='contract', correction=True,
        report_name='[기재정정]단일판매ㆍ공급계약체결', text='private body', sha256=HASH)))
    target.chmod(0o600)
    receipt = dict(observed_at=AT.isoformat(), sha256=HASH, session='2026-12-18',
                   document_sha256=sha256(target.read_bytes()).hexdigest())
    (directory / 'receipt.json').write_text(json.dumps(receipt))
    (directory / 'receipt.json').chmod(0o600)
    assert export_packet(root, AT.date(), AT)['documents']['filings'] == []
    documents = export_packet(root, AT.date(), AT + timedelta(seconds=1))['documents']
    assert documents['filings'][0]['correction'] is True
    assert documents['filings'][0]['known_at'] == AT.isoformat()
    assert 'private body' not in str(documents)
    target.write_text('{}')
    result = export_packet(root, AT.date(), AT + timedelta(seconds=1))
    assert result['documents']['filings'] == []
    assert result['documents']['invalid'] == 1
