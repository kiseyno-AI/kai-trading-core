import csv
from datetime import date
from hashlib import sha256
import json
import sqlite3
from contextlib import closing

import pytest

from app.krx_archive.flow import import_flow
from app.krx_archive.history import read_archive
from app.krx_archive.investor_history import build_holdings, holdings_as_of


def test_pension_groups_keep_the_provider_spelling_and_market_scope():
    groups = ['연기금 등', '연기금등', '연기금']
    rows = [
        dict(category='investor_flow_market', market='KOSPI', scope_type='market', scope_key='KOSPI',
             market_date=f'2026-12-{day}', captured_at=f'2026-12-{day}T19:30:00+09:00', source='pykrx',
             payload=json.dumps({'investor_groups': [
                 {'investor_type': group, 'net_volume': -40}, {'investor_type': '전체', 'net_volume': 0},
             ]}))
        for day, group in enumerate(groups, 14)
    ]
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('CREATE TABLE instruments(symbol_id INTEGER, symbol TEXT)')
        import_flow(db, lambda _: rows)
        assert db.execute(
            "SELECT symbol, investor, net_volume FROM flow_investors WHERE investor!='전체' ORDER BY market_date"
        ).fetchall() == [(None, group, -40) for group in groups]


def releases(root, *inputs):
    with (root / 'releases.csv').open('w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(('period_end', 'published_on', 'rows', 'sha256'))
        for period, published, count, content in inputs:
            raw = content.encode('cp949')
            (root / f"nps_{period.replace('-', '')}.csv").write_bytes(raw)
            writer.writerow((period, published, count, sha256(raw).hexdigest()))


_RECENT = ('번호,종목명,평가액(억 원),자산군 내 비중(퍼센트),지분율(퍼센트)\r\n'
           '1,종목가,300,7.26,1.5\r\n,종목나,0,0,0\r\n')


def test_whole_publication_is_visible_only_after_release(tmp_path):
    releases(tmp_path,
             ('2017-12-31', '2018-12-14', 1,
              '번호,종목명,평가액(억원),자산군 내 비중,지분율(%)\n1,이전종목,10,0.025 ,2\n'),
             ('2023-12-31', '2024-10-07', 2, _RECENT))
    with read_archive(build_holdings(tmp_path, tmp_path)) as db:
        assert holdings_as_of(db, date(2018, 12, 14)) == []
        assert holdings_as_of(db, date(2024, 10, 7)) == [('2017-12-31', '이전종목', 10, None, 2)]
        assert holdings_as_of(db, date(2024, 10, 8)) == [
            ('2023-12-31', '종목가', 300, 7.26, 1.5),
            ('2023-12-31', '종목나', 0, 0, 0),
        ]


@pytest.mark.parametrize('period,published,count,content', [
    ('2023-12-31', '2024-10-07', 3, _RECENT),
    ('2023-12-31', '2023-12-31', 2, _RECENT),
    ('2023-01-01', '2024-10-07', 2, _RECENT),
    ('2023-12-31', '2024-10-07', 2, _RECENT.replace('1.5', '100.1')),
    ('2023-12-31', '2024-10-07', 2, _RECENT.replace('억 원', '원')),
    ('2023-12-31', '2024-10-07', 2, _RECENT.replace('종목가', '종목나')),
])
def test_invalid_releases_never_publish(tmp_path, period, published, count, content):
    releases(tmp_path, (period, published, count, content))
    with pytest.raises((ValueError, sqlite3.IntegrityError)):
        build_holdings(tmp_path, tmp_path)
    assert not (tmp_path / 'pension_holdings.sqlite3').exists()


def test_recheck_input_digest_before_reusing_sealed_archive(tmp_path):
    releases(tmp_path, ('2023-12-31', '2024-10-07', 2, _RECENT))
    output = build_holdings(tmp_path, tmp_path)
    before = output.read_bytes()
    (tmp_path / 'nps_20231231.csv').write_bytes(b'changed')
    with pytest.raises(ValueError, match='digest'):
        build_holdings(tmp_path, tmp_path)
    assert output.read_bytes() == before
