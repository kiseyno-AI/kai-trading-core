from contextlib import closing
from datetime import datetime
from decimal import Decimal
import sqlite3

import pytest

from app.krx_archive.industry import convert
from app.krx_archive.supplements import as_of, import_supplements

_REV = 'OECD.SDD.STES:DSD_STES_REVISIONS@DF_STES_REVISIONS(4.0)'
_FIELDS = 'REF_AREA,FREQ,MEASURE,UNIT_MEASURE,ACTIVITY,EDITION,TIME_PERIOD,OBS_VALUE,OBS_STATUS,UNIT_MULT,DECIMALS,BASE_PER'
_CAPTURE = datetime.fromisoformat('2025-05-18T12:10:00Z')


def test_only_same_edition_pairs_enter_the_archived_year_over_year_series(tmp_path):
    raw, inputs = tmp_path / 'raw', tmp_path / 'inputs'
    raw.mkdir()
    inputs.mkdir()
    (raw / 'vintages.csv').write_text(
        f'DATAFLOW,{_FIELDS}\n'
        f'{_REV},KOR,M,PRVM,IX,BTE,202504,2024-02,120,A,0,2,2015\n'
        f'{_REV},KOR,M,PRVM,IX,BTE,202504,2025-02,150,A,0,2,2015\n'
        f'{_REV},KOR,M,PRVM,IX,BTE,202505,2024-02,80,A,0,2,2015\n'
        f'{_REV},KOR,M,PRVM,IX,BTE,202505,2025-02,84,A,0,2,2015\n'
    )
    convert(raw, inputs, _CAPTURE)
    with closing(sqlite3.connect(':memory:')) as db:
        assert import_supplements(db, inputs)['industry'] == 2
        assert not list(as_of(db, 'industry', datetime.fromisoformat('2025-05-01T02:00:00Z')))
        first, = as_of(db, 'industry', datetime.fromisoformat('2025-05-02T00:00:00Z'))
        assert (first['series'], first['observation_date']) == ('KOR_PRVM_BTE_YOY', '2025-02-28')
        assert first['value'] == Decimal('25') and first['unit'] == 'percent'
        revised, = as_of(db, 'industry', _CAPTURE)
        assert revised['value'] == Decimal('5')


def test_no_historical_use_of_current_production_or_unadjusted_series(tmp_path):
    raw, inputs = tmp_path / 'raw', tmp_path / 'inputs'
    raw.mkdir()
    inputs.mkdir()
    dataflow = 'OECD.SDD.STES:DSD_STES@DF_INDSERV(4.3)'
    (raw / 'production.csv').write_text(
        'STRUCTURE,STRUCTURE_ID,ACTION,REF_AREA,FREQ,MEASURE,UNIT_MEASURE,ACTIVITY,'
        'ADJUSTMENT,TRANSFORMATION,TIME_HORIZ,METHODOLOGY,TIME_PERIOD,OBS_VALUE,OBS_STATUS,UNIT_MULT,BASE_PER\n'
        f'DATAFLOW,{dataflow},I,KOR,M,PRVM,IX,F,Y,_Z,_Z,N,2022-02,105,A,0,2015\n'
        f'DATAFLOW,{dataflow},I,KOR,M,PRVM,IX,F,N,_Z,_Z,N,2022-02,99,A,0,2015\n'
        f'DATAFLOW,{dataflow},I,KOR,M,PRVM,IX,F,Y,_Z,_Z,N,2023-02,94.5,A,0,2015\n'
        f'DATAFLOW,{dataflow},I,KOR,M,PRVM,IX,F,N,_Z,_Z,N,2023-02,100,A,0,2015\n'
    )
    convert(raw, inputs, _CAPTURE)
    with closing(sqlite3.connect(':memory:')) as db:
        assert import_supplements(db, inputs)['industry'] == 1
        assert not list(as_of(db, 'industry', datetime.fromisoformat('2025-05-18T12:09:59Z')))
        current, = as_of(db, 'industry', _CAPTURE)
        assert current['value'] == Decimal('-10') and current['industry'] == 'construction'
        assert current['series'] == 'KOR_PRVM_F_YOY'


@pytest.mark.parametrize('old, new', [
    ('DATAFLOW,', 'DATAFLOW,REF_AREA,'),
    ('DATAFLOW,', 'FLOW,'),
    ('KOR,', 'USA,'),
    ('XDC,', 'USD,'),
    ('202504,', '202506,'),
    ('202504,', '202502,'),
    (',A,0,', ',A,3,'),
    (',A,0,', ',BAD,0,'),
    (',123,', ',NaN,'),
])
def test_malformed_release_cannot_publish_partial_output(tmp_path, old, new):
    source = tmp_path / 'vintages.csv'
    csv_text = (f'DATAFLOW,{_FIELDS}\n'
                f'{_REV},KOR,M,EX,XDC,_T,202504,2024-02,123,A,0,0,\n'
                f'{_REV},KOR,M,EX,XDC,_T,202504,2025-02,0,A,0,0,\n')
    source.write_text(csv_text.replace(old, new))
    with pytest.raises(ValueError):
        convert(tmp_path, tmp_path, _CAPTURE)
    assert not (tmp_path / 'industry.csv').exists()


def test_estimates_remain_unknown_and_zero_exports_stay_real(tmp_path):
    source = tmp_path / 'vintages.csv'
    source.write_text(
        f'DATAFLOW,{_FIELDS}\n'
        f'{_REV},KOR,M,EX,XDC,_T,202504,2024-02,123,A,0,0,\n'
        f'{_REV},KOR,M,EX,XDC,_T,202504,2025-02,0,A,0,0,\n'
        f'{_REV},KOR,M,IM,XDC,_T,202504,2024-02,1,E,0,0,\n'
        f'{_REV},KOR,M,IM,XDC,_T,202504,2025-02,10,A,0,0,\n'
    )
    convert(tmp_path, tmp_path, _CAPTURE)
    with pytest.raises(FileExistsError):
        convert(tmp_path, tmp_path, _CAPTURE)
    with closing(sqlite3.connect(':memory:')) as db:
        assert import_supplements(db, tmp_path)['industry'] == 2
        assert {r['series']: r['value'] for r in as_of(db, 'industry', _CAPTURE)} == {
            'KOR_IM_YOY': None, 'KOR_EX_YOY': Decimal('-100'),
        }


@pytest.mark.parametrize('missing_month', ['2025-02', '2024-02'])
def test_internal_gap_in_new_edition_replaces_prior_growth_with_unknown(tmp_path, missing_month):
    months = ['2024-01', '2024-02', '2024-03', '2025-01', '2025-02', '2025-03']
    (tmp_path / 'vintages.csv').write_text(
        f'DATAFLOW,{_FIELDS}\n'
        + ''.join(f'{_REV},KOR,M,EX,XDC,_T,{edition},{month},20,A,0,0,\n'
                  for edition in ('202504', '202505') for month in months
                  if edition == '202504' or month != missing_month)
    )
    convert(tmp_path, tmp_path, _CAPTURE)
    with closing(sqlite3.connect(':memory:')) as db:
        import_supplements(db, tmp_path)
        earlier = as_of(db, 'industry', datetime.fromisoformat('2025-05-02T00:00:00Z'))
        assert {r['observation_date']: r['value'] for r in earlier} == {
            '2025-01-31': 0, '2025-02-28': 0, '2025-03-31': 0,
        }
        assert {r['observation_date']: r['value'] for r in as_of(db, 'industry', _CAPTURE)} == {
            '2025-01-31': 0, '2025-02-28': None, '2025-03-31': 0,
        }
