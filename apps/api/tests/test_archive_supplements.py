from contextlib import closing
from datetime import datetime
from hashlib import sha256
import sqlite3

import pytest

from app.krx_archive.supplements import as_of, import_supplements


_ACTIONS = 'event_id,symbol,event,effective_date,index_code,value,known_at,source\n'
_INDUSTRY = 'industry,series,observation_date,value,unit,known_at,source\n'
_CONSENSUS = 'symbol,metric,period_end,value,unit,known_at,source\n'


def test_revisions_respect_release_instant_and_forecast_period(tmp_path):
    content = (_CONSENSUS +
               '005930,eps,2026-12-31,0,KRW,2026-05-07T09:00:00+09:00,Vendor\n'
               '005930,eps,2026-12-31,-11,KRW,2026-05-07T10:00:00+09:00,Vendor\n')
    path = tmp_path / 'consensus.csv'
    path.write_text(content, encoding='utf-8-sig')
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('BEGIN')
        assert import_supplements(db, tmp_path) == {'actions': 0, 'industry': 0, 'consensus': 2}
        assert db.in_transaction
        assert list(as_of(db, 'consensus', datetime.fromisoformat('2026-05-06T23:59:59Z'))) == []
        earlier, = as_of(db, 'consensus', datetime.fromisoformat('2026-05-07T00:00:00Z'))
        assert earlier['value'] == 0 and earlier['symbol'] == '005930'
        assert earlier['file_sha256'] == sha256(path.read_bytes()).hexdigest()
        later, = as_of(db, 'consensus', datetime.fromisoformat('2026-05-07T01:00:00Z'))
        assert later['value'] == -11


def test_effective_action_dates_follow_latest_notice_and_korean_day(tmp_path):
    (tmp_path / 'actions.csv').write_text(
        _ACTIONS +
        'a1,005930,index_add,2026-05-01,K200,,2026-04-01T00:00:00Z,Issuer\n'
        'a1,005930,index_add,2026-06-01,K200,,2026-04-28T00:00:00Z,Issuer\n'
        'a2,000660,delisting_settlement,2026-05-01,,0,2026-05-11T00:00:00Z,Issuer\n'
    )
    (tmp_path / 'industry.csv').write_text(
        _INDUSTRY +
        'semis,exports,2026-05-01,,USD,2026-05-11T00:00:00Z,Vendor\n'
        'semis,exports,2026-05-01,75,USD,2026-05-12T00:00:00Z,Vendor\n'
    )
    with closing(sqlite3.connect(':memory:')) as db:
        assert import_supplements(db, tmp_path) == {'actions': 3, 'industry': 2, 'consensus': 0}
        before = datetime.fromisoformat('2026-05-10T00:00:00Z')
        assert not list(as_of(db, 'actions', before))
        assert not list(as_of(db, 'industry', before))
        prior = datetime.fromisoformat('2026-05-11T00:00:00Z')
        settlement, = as_of(db, 'actions', prior)
        assert settlement['value'] == 0 and settlement['event'] == 'delisting_settlement'
        partial, = as_of(db, 'industry', prior)
        assert partial['value'] is None
        june = datetime.fromisoformat('2026-05-31T15:00:00Z')
        revised, = as_of(db, 'industry', june)
        assert revised['value'] == 75
        assert {row['event_id'] for row in as_of(db, 'actions', june)} == {'a1', 'a2'}
        with pytest.raises(ValueError):
            list(as_of(db, 'actions', datetime(2026, 6, 1)))


@pytest.mark.parametrize('invalid', [
    'a,005930,stock_split,2026-05-01,,0,2026-05-01T10:00:00Z,A',
    'a,005930,index_add,2026-05-01,,,2026-05-01T10:00:00Z,A',
    'a,005930,index_remove,2026-05-01,IDX,,2026-05-01T10:00:00,A',
    'a,005930,index_add,2026-02-29,IDX,,2026-05-01T10:00:00Z,A',
    'a,005930,delisting_settlement,2026-05-01,,NaN,2026-05-01T10:00:00Z,A',
    'a,005930,delisting_settlement,2026-05-01,,-10,2026-05-01T10:00:00Z,A',
    'a,005930,delisting_settlement,2026-05-01,,1000,2026-05-01T10:00:00Z,',
    'a,005930,delisting_settlement,2026-05-01,,1000,2026-05-01T10:00:00Z,A,extra',
    'a,005930,unknown,2026-05-01,,,2026-05-01T10:00:00Z,A',
])
def test_invalid_events_fail_closed(tmp_path, invalid):
    (tmp_path / 'actions.csv').write_text(_ACTIONS + invalid)
    with closing(sqlite3.connect(':memory:')) as db, pytest.raises(ValueError):
        import_supplements(db, tmp_path)


def test_duplicate_revision_rejected_even_with_different_offsets(tmp_path):
    (tmp_path / 'industry.csv').write_text(
        _INDUSTRY +
        'steel,index,2026-02-28,103,points,2026-03-03T10:00:00+09:00,A\n'
        'steel,index,2026-02-28,104,points,2026-03-03T01:00:00Z,A\n'
    )
    with closing(sqlite3.connect(':memory:')) as db, pytest.raises(sqlite3.IntegrityError):
        import_supplements(db, tmp_path)


def test_only_designated_regular_files_allowed(tmp_path):
    other = tmp_path / 'unused.csv'
    other.write_text(_INDUSTRY + 'steel,index,2026-02-28,103,points,2026-03-03T10:00:00+09:00,A')
    with closing(sqlite3.connect(':memory:')) as db, pytest.raises(ValueError):
        import_supplements(db, tmp_path)
    (tmp_path / 'industry.csv').symlink_to(other)
    with closing(sqlite3.connect(':memory:')) as db, pytest.raises(ValueError):
        import_supplements(db, tmp_path)
