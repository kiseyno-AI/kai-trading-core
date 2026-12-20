import sqlite3
from contextlib import closing
from datetime import datetime, timedelta

import pytest
from sqlalchemy.exc import ProgrammingError

from app.db import isolated_engine
from app.krx_archive import access
from app.krx_archive.text_snapshot import snapshot


@pytest.fixture
def source():
    with isolated_engine.connect() as conn:
        # Shadow every source relation on this one test connection.
        for sql in (
            'CREATE TEMP TABLE symbols (id int primary key, symbol text, market text)',
            '''CREATE TEMP TABLE external_news_items (
                id int primary key, url text, provider text, title text,
                published_at timestamptz, collected_at timestamptz,
                created_at timestamptz default now(), updated_at timestamptz default now())''',
            '''CREATE TEMP TABLE external_news_item_symbols (
                external_news_item_id int, symbol_id int, associated_at timestamptz)''',
            '''CREATE TEMP TABLE external_news_item_classifications (
                id int primary key, external_news_item_id int, classified_at timestamptz, classifier_version text)''',
            '''CREATE TEMP TABLE market_news_items (
                id int primary key, url_hash text, provider text, topic_key text, region text, title text,
                published_at timestamptz, first_seen_at timestamptz,
                created_at timestamptz default now(), updated_at timestamptz default now())''',
            "INSERT INTO symbols VALUES (1,'000001','KOSPI'),(2,'000002','KOSDAQ')",
            """INSERT INTO external_news_items VALUES
                (1,'https://example.invalid/private','test','original',
                    '2024-01-01 00:00Z','2024-01-02 00:00Z','2024-01-02 00:00Z','2024-01-02 00:00Z')""",
            "INSERT INTO external_news_item_symbols VALUES (1,1,'2024-01-03 00:00Z')",
            """INSERT INTO market_news_items VALUES
                (1,repeat('b',64),'test','line_auto','INT','tariff',NULL,now())""",
        ):
            conn.exec_driver_sql(sql)
        conn.commit()
        yield conn


def test_initial_snapshot_respects_article_and_link_time(source, tmp_path):
    tmp_path = tmp_path.resolve()
    snapshot(tmp_path, source)
    assert not source.in_transaction()
    path = tmp_path / 'news.sqlite3'
    assert path.stat().st_mode & 0o077 == 0
    assert b'example.invalid' not in path.read_bytes()
    with closing(sqlite3.connect(path)) as db:
        db.row_factory = sqlite3.Row
        market, stock = db.execute('SELECT * FROM news_current ORDER BY kind')
        assert market['topic_key'] == 'line_auto'
        assert market['published_at'] is market['available_at'] is None
        assert stock['symbol'] == '000001'
        assert stock['classified_at'] is None
        assert datetime.fromisoformat(stock['source_available_at']) == datetime.fromisoformat('2024-01-03T00:00Z')
        assert datetime.fromisoformat(stock['available_at']) >= (
            datetime.fromisoformat(stock['observed_at']) + timedelta(seconds=90)
        )


def test_repeat_append_correction_and_return_to_original(source, tmp_path):
    tmp_path = tmp_path.resolve()
    assert snapshot(tmp_path, source) == {'stock': 1, 'market': 1}
    assert snapshot(tmp_path, source) == {'stock': 0, 'market': 0}
    for title in ('revised', 'tariff'):
        with source.begin():
            source.exec_driver_sql('UPDATE market_news_items SET title=%s', (title,))
        assert snapshot(tmp_path, source) == {'stock': 0, 'market': 1}
    with closing(sqlite3.connect(tmp_path / 'news.sqlite3')) as db:
        assert db.execute("SELECT title,version FROM news WHERE kind='market' ORDER BY version").fetchall() == [
            ('tariff', 1), ('revised', 2), ('tariff', 3),
        ]
        assert db.execute("SELECT version FROM news_current WHERE kind='market'").fetchall() == [(3,)]


def test_late_links_and_classifications_preserve_earlier_evidence(source, tmp_path):
    tmp_path = tmp_path.resolve()
    with source.begin():
        source.exec_driver_sql("""INSERT INTO external_news_items
            SELECT i, 'u', 'p', 't', now(), '2024-01-01 00:00Z' FROM generate_series(2,5000) i""")
    snapshot(tmp_path, source)
    with source.begin():
        source.exec_driver_sql("INSERT INTO external_news_item_symbols VALUES (3000,2,now())")
        source.exec_driver_sql("INSERT INTO external_news_item_classifications VALUES (1,3000,now(),'v1')")
    assert snapshot(tmp_path, source) == {'stock': 1, 'market': 0}
    with source.begin():
        source.exec_driver_sql("INSERT INTO external_news_item_symbols VALUES (1,2,now())")
        source.exec_driver_sql("INSERT INTO external_news_item_classifications VALUES (2,3000,now(),'v2')")
    assert snapshot(tmp_path, source) == {'stock': 2, 'market': 0}
    with closing(sqlite3.connect(tmp_path / 'news.sqlite3')) as db:
        assert db.execute('SELECT classifier_version FROM news WHERE id=3000 ORDER BY version').fetchall() == [
            ('v1',), ('v2',),
        ]
        assert db.execute("SELECT count(*) FROM news_current WHERE kind='stock'").fetchone()[0] == 3


def test_topic_failure_rolls_back_stock_and_checkpoints_together(source, tmp_path):
    tmp_path = tmp_path.resolve()
    snapshot(tmp_path, source)
    with source.begin():
        source.exec_driver_sql("UPDATE external_news_items SET title='modified'")
        source.exec_driver_sql('ALTER TABLE market_news_items RENAME COLUMN title TO missing')
    with pytest.raises(ProgrammingError):
        snapshot(tmp_path, source)
    assert not source.in_transaction()
    with closing(sqlite3.connect(tmp_path / 'news.sqlite3')) as db:
        assert db.execute("SELECT title FROM news WHERE kind='stock'").fetchall() == [('original',)]
    with source.begin():
        source.exec_driver_sql('ALTER TABLE market_news_items RENAME COLUMN missing TO title')
    assert snapshot(tmp_path, source) == {'stock': 1, 'market': 0}


def test_snapshot_uses_a_read_only_source(source, tmp_path):
    tmp_path = tmp_path.resolve()
    # Prove the transaction is read-only at the point of the actual article query.
    with source.begin():
        source.exec_driver_sql('ALTER TABLE external_news_items RENAME TO articles')
        source.exec_driver_sql("""
            CREATE TEMP VIEW external_news_items AS
            SELECT * FROM articles WHERE current_setting('transaction_read_only') = 'on' AND
                current_setting('transaction_isolation') = 'repeatable read'
        """)
    assert snapshot(tmp_path, source)['stock'] == 1


def test_reject_unrelated_private_database_and_symlink_output(source, tmp_path):
    tmp_path = tmp_path.resolve()
    path = tmp_path / 'news.sqlite3'
    unrelated = tmp_path / 'unrelated.sqlite3'
    unrelated.touch(mode=0o600)
    with closing(sqlite3.connect(unrelated)) as db:
        db.execute('CREATE TABLE checkpoint (observed_at TEXT, cursors TEXT)')
    path.symlink_to(unrelated)
    with pytest.raises(ValueError):
        snapshot(tmp_path, source)
    path.unlink()
    unrelated.rename(path)
    before = path.read_bytes()
    with pytest.raises(ValueError):
        snapshot(tmp_path, source)
    assert path.read_bytes() == before


def test_rolling_audit_finds_out_of_band_revisions_without_replaying_published_at(source, tmp_path):
    tmp_path = tmp_path.resolve()
    with source.begin():
        source.exec_driver_sql("""INSERT INTO market_news_items
            SELECT i,repeat('a',64),'test','line_auto','INT','old','2025-01-01 00:00Z','2025-01-02 00:00Z'
            FROM generate_series(2,2050) i""")
    snapshot(tmp_path, source)
    with source.begin():
        source.exec_driver_sql("UPDATE market_news_items SET title='new' WHERE id=1500")
    assert snapshot(tmp_path, source)['market'] == 0
    assert snapshot(tmp_path, source)['market'] == 1
    with closing(sqlite3.connect(tmp_path / 'news.sqlite3')) as db:
        old, new = db.execute('SELECT title,available_at FROM news WHERE id=1500 ORDER BY version')
        assert (old[0], new[0]) == ('old', 'new')
        assert old[1] < new[1]


def test_initial_failure_leaves_no_published_archive(source, tmp_path):
    tmp_path = tmp_path.resolve()
    with source.begin():
        source.exec_driver_sql('ALTER TABLE market_news_items RENAME COLUMN title TO missing')
    with pytest.raises(ProgrammingError):
        snapshot(tmp_path, source)
    assert not (tmp_path / 'news.sqlite3').exists()


def test_reject_parent_alias_before_creating_output(source, tmp_path):
    tmp_path = tmp_path.resolve()
    direct = tmp_path / 'root'
    direct.mkdir(mode=0o700)
    alias = tmp_path / 'linked'
    alias.symlink_to(direct, target_is_directory=True)
    with pytest.raises(ValueError):
        snapshot(alias / 'new', source)
    assert not (direct / 'new').exists()


def test_collection_finishing_after_cutoff_belongs_to_next_window(source, tmp_path, monkeypatch):
    tmp_path = tmp_path.resolve()
    snapshot(tmp_path, source)
    with source.begin():
        source.exec_driver_sql("UPDATE external_news_items SET title='revision'")
    cutoff = datetime.fromisoformat('2099-01-01T08:00:00+09:00')
    finished = datetime.fromisoformat('2099-01-01T08:00:02+09:00')
    clock = iter((cutoff - timedelta(seconds=2), finished))
    monkeypatch.setattr(access, 'now', lambda: next(clock))
    snapshot(tmp_path, source)
    with closing(sqlite3.connect(tmp_path / 'news.sqlite3')) as db:
        assert db.execute(
            "SELECT title FROM news WHERE kind='stock' AND available_at < ? ORDER BY version DESC",
            (cutoff.isoformat(),),
        ).fetchall() == [('original',)]
        known, available = db.execute(
            "SELECT observed_at, available_at FROM news_current WHERE kind='stock'"
        ).fetchone()
        assert datetime.fromisoformat(known) < cutoff < finished <= datetime.fromisoformat(available)


def test_overrun_aborts_snapshot_before_it_can_be_backdated(source, tmp_path, monkeypatch):
    tmp_path = tmp_path.resolve()
    started = datetime.fromisoformat('2099-01-01T07:59:59+09:00')
    clock = iter((started, started + timedelta(seconds=90)))
    monkeypatch.setattr(access, 'now', lambda: next(clock))
    with pytest.raises(TimeoutError):
        snapshot(tmp_path, source)
    assert not (tmp_path / 'news.sqlite3').exists()
