from datetime import UTC, datetime, timedelta

import pytest

from app.krx_archive.actions import archive_actions
from app.krx_archive.history import read_archive
from app.krx_archive.supplements import as_of


def _sheet(root, name, columns, rows):
    header = ''.join(f'<th>{col}</th>' for col in columns.split(','))
    body = ''.join('<tr>' + ''.join(f'<td>{v}</td>' for v in row) + '</tr>' for row in rows)
    (root / name).write_bytes(f'<table><tr>{header}</tr>{body}</table>'.encode('euc-kr'))


@pytest.fixture
def source(tmp_path):
    _sheet(tmp_path, 'listings.xls', '회사명,종목코드,상장일,상장유형,증권구분,업종,국적,상장주선인/<br/>지정자문인', [
        ['A', '0001A0', '2019-03-04', '신규상장', '주권', '', '한국', ''],
        ['B', '000002', '2020-01-02', '이전상장', '주권', '', '한국', ''],
    ])
    _sheet(tmp_path, 'delisting.xls', '번호,회사명,종목코드,폐지일자,폐지사유,비고', [
        ['2', 'B', '000002', '2020-01-02', '코스닥시장 이전상장', ''],
        ['1', 'B', '000002', '2021-02-01', '피흡수합병', ''],
    ])
    _sheet(tmp_path, 'changes.xls', '회사명,종목코드,상장(예정)일,상장방식,발행주식수,액면가,발행사유', [
        ['A', '0001A0', '2022-02-03', '변경상장', '-1,000', '500', '액면병합'],
    ])
    return tmp_path


def test_moves_and_proposed_dates_do_not_create_effective_exits_or_splits(source):
    before = datetime.now(UTC) - timedelta(seconds=1)
    archive = archive_actions(source, source)
    assert archive == source / 'actions.sqlite3'
    with read_archive(archive) as db:
        assert not list(as_of(db, 'actions', before))
        events = list(as_of(db, 'actions', datetime.now(UTC)))
        assert sorted((e['symbol'], e['event'], e['effective_date'], e['value']) for e in events) == [
            ('000002', 'delisting', '2021-02-01', None), ('0001A0', 'listing', '2019-03-04', None)]
        assert db.execute('SELECT symbol, day FROM kind_transfers').fetchall() == [('000002', '2020-01-02')]
        assert db.execute('SELECT symbol, proposed_day, share_change FROM kind_issues').fetchall() == [
            ('0001A0', '2022-02-03', -1000)]


@pytest.mark.parametrize(('name', 'old', 'new'), [
    ('listings.xls', '이전상장', '신규상장'),
    ('delisting.xls', '코스닥시장 이전상장', '피흡수합병'),
    ('delisting.xls', '코스닥시장 이전상장', '새시장 이전상장'),
    ('delisting.xls', '폐지일자', '공시일자'),
    ('delisting.xls', '피흡수합병', ''),
    ('delisting.xls', '<td>2</td>', '<td>3</td>'),
    ('listings.xls', '0001A0', '0A1170'),
    ('changes.xls', '2022-02-03', '2022-02-31'),
    ('changes.xls', '2022-02-03', '2999-01-01'),
    ('changes.xls', '0001A0', 'AB1234'),
    ('changes.xls', '변경상장', '기타'),
    ('changes.xls', '-1,000', '-1,00'),
    ('changes.xls', '</table>', ''),
])
def test_invalid_or_incomplete_download_does_not_publish(source, name, old, new):
    path = source / name
    path.write_bytes(path.read_bytes().replace(old.encode('euc-kr'), new.encode('euc-kr')))
    with pytest.raises(ValueError):
        archive_actions(source, source)
    assert not (source / 'actions.sqlite3').exists()


def test_reuse_preserves_first_capture_and_rejects_overwrites(source):
    original = archive_actions(source, source)
    assert archive_actions(source, source) == original
    path = source / 'changes.xls'
    path.write_bytes(path.read_bytes().replace(b'1,000', b'2,000'))
    with pytest.raises(ValueError, match='source changed'):
        archive_actions(source, source)
    with read_archive(original) as db:
        assert db.execute('SELECT share_change FROM kind_issues').fetchone() == (-1000,)


def test_input_symlinks_are_not_followed(source):
    path = source / 'changes.xls'
    path.symlink_to(path.rename(source / 'other.xls'))
    with pytest.raises(ValueError):
        archive_actions(source, source)


def test_exit_reason_and_listing_type_stay_with_the_original_identity(source):
    with read_archive(archive_actions(source, source)) as db:
        events = db.execute("""
            SELECT a.symbol, d.issuer, d.description, a.value FROM actions a
            JOIN kind_details d USING (event_id) ORDER BY a.symbol
        """).fetchall()
        assert events == [('000002', 'B', '피흡수합병', None), ('0001A0', 'A', '신규상장', None)]


@pytest.mark.parametrize(('name', 'old', 'new'), [
    ('listings.xls', '<td>이전상장</td>', '<td>이전상장</td><td></td>'),
    ('listings.xls', '2019-03-04', '2020-01-02'),
    ('listings.xls', '신규상장', '이전상장'),
    ('delisting.xls', '2021-02-01', '2020-01-02'),
    ('changes.xls', '액면병합', ''),
])
def test_malformed_or_ambiguous_events_are_quarantined(source, name, old, new):
    path = source / name
    content = path.read_text('euc-kr').replace(old, new)
    if old == '2019-03-04':
        content = content.replace('0001A0', '000002')
    path.write_text(content, encoding='euc-kr')
    with pytest.raises(ValueError):
        archive_actions(source, source)
