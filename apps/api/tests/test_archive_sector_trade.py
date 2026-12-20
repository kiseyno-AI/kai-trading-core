from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal
import json
import sqlite3

import pytest

from app.krx_archive.sector_trade import convert
from app.krx_archive.supplements import as_of, import_supplements

_CAPTURE = datetime.fromisoformat('2025-04-24T00:00:00Z')


def _save(folder, period, amount, /, **overrides):
    row = {
        'typeCode': 'C', 'freqCode': 'A' if len(period) == 4 else 'M', 'period': period,
        'reporterCode': 410, 'reporterISO': 'KOR', 'partnerCode': 0, 'partner2Code': 0,
        'flowCode': 'X', 'motCode': 0, 'customsCode': 'C00', 'aggrLevel': 4,
        'cmdCode': '8542', 'classificationCode': 'H6', 'classificationSearchCode': 'HS',
        'isOriginalClassification': True, 'isAggregate': True,
        'primaryValue': amount, 'fobvalue': amount, 'refYear': int(period[:4]),
        'refMonth': int(period[4:] or 52), **overrides,
    }
    (folder / f'{period}.json').write_text(json.dumps({'count': 1, 'data': [row], 'error': ''}))


def test_annual_totals_and_months_have_distinct_growth_and_no_early_access(tmp_path):
    for period, usd in [('2023', 1000), ('2024', 1150), ('202312', 100), ('202412', 75)]:
        _save(tmp_path, period, usd)
    receipt = convert(tmp_path, tmp_path, _CAPTURE)
    assert len(receipt['sha256']) == 4
    with closing(sqlite3.connect(':memory:')) as db:
        import_supplements(db, tmp_path)
        assert not list(as_of(db, 'industry', _CAPTURE - timedelta(seconds=1)))
        results = {r['series']: (r['value'], r['unit']) for r in as_of(db, 'industry', _CAPTURE)
                   if r['observation_date'] == '2024-12-31'}
        assert results == {
            'KOR_X_H6_8542_A': (Decimal('1150'), 'USD'),
            'KOR_X_H6_8542_A_YOY': (Decimal('15'), 'percent'),
            'KOR_X_H6_8542_M': (Decimal('75'), 'USD'),
            'KOR_X_H6_8542_M_YOY': (Decimal('-25'), 'percent'),
        }


@pytest.mark.parametrize('wrong', [
    {'reporterCode': 392}, {'partnerCode': 156}, {'partner2Code': 826}, {'flowCode': 'M'},
    {'period': '202312'}, {'refMonth': 52}, {'freqCode': 'A'}, {'customsCode': 'C01'},
    {'motCode': 1}, {'isOriginalClassification': False}, {'classificationCode': 'HS'},
    {'fobvalue': 1}, {'primaryValue': None}, {'cmdCode': 'TOTAL'}, {'fobvalue': True},
])
def test_wrong_flow_or_ambiguous_value_cannot_publish_partial_data(tmp_path, wrong):
    _save(tmp_path, '202312', 20)
    _save(tmp_path, '202412', 16, **wrong)
    with pytest.raises(ValueError):
        convert(tmp_path, tmp_path, _CAPTURE)
    assert not (tmp_path / 'industry.csv').exists()


def test_revision_change_zero_denominator_and_missing_month_stay_unknown(tmp_path):
    for period, usd, edition in [('2021', 11, 'H5'), ('2022', 8, 'H6'), ('2023', 0, 'H6'),
                                 ('2024', 9, 'H6'), ('202202', 10, 'H6'), ('202402', 12, 'H6')]:
        _save(tmp_path, period, usd, classificationCode=edition)
    convert(tmp_path, tmp_path, _CAPTURE)
    with pytest.raises(FileExistsError, match='fresh output directory'):
        convert(tmp_path, tmp_path, _CAPTURE)
    with closing(sqlite3.connect(':memory:')) as db:
        import_supplements(db, tmp_path)
        results = {r['observation_date']: r['value'] for r in as_of(db, 'industry', _CAPTURE)
                   if r['series'].endswith('_YOY')}
        assert results == {
            '2021-12-31': None, '2022-12-31': None, '2023-12-31': Decimal('-100'),
            '2024-12-31': None, '2022-02-28': None, '2024-02-29': None,
        }


@pytest.mark.parametrize('issue', [
    'duplicate', 'ambiguous_edition', 'count', 'provider_error', 'empty', 'unclosed', 'naive', 'symlink',
])
def test_invalid_batch_is_not_published(tmp_path, issue):
    _save(tmp_path, '2024', 127)
    path = tmp_path / '2024.json'
    payload = json.loads(path.read_text())
    captured = _CAPTURE
    if issue in ('duplicate', 'ambiguous_edition'):
        row = dict(payload['data'][0])
        if issue == 'ambiguous_edition':
            row.update(cmdCode='8703', classificationCode='H5')
        payload['data'].append(row)
        payload['count'] = 2
    elif issue == 'count':
        payload['count'] = True
    elif issue == 'provider_error':
        payload['error'] = 'failure'
    elif issue == 'empty':
        payload.update(data=[], count=0)
    elif issue == 'unclosed':
        captured = datetime.fromisoformat('2024-12-31T09:00:00Z')
    elif issue == 'naive':
        captured = captured.replace(tzinfo=None)
    elif issue == 'symlink':
        (tmp_path / '202312.json').symlink_to(path)
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError):
        convert(tmp_path, tmp_path, captured)
    assert not (tmp_path / 'industry.csv').exists()


_EU = ('DATAFLOW,LAST UPDATE,freq,reporter,partner,product,flow,indicators,TIME_PERIOD,OBS_VALUE\n'
       'ESTAT:DS-045409(1.0),16/03/25 11:00:00,M,EU27_2020,KR,8542,1,VALUE_IN_EUROS,2024-12,109\n')


def test_eu_imports_do_not_replace_korean_export_values(tmp_path):
    _save(tmp_path, '202412', 840)
    (tmp_path / 'eurostat.csv').write_text(_EU)
    receipt = convert(tmp_path, tmp_path, _CAPTURE)
    with closing(sqlite3.connect(':memory:')) as db:
        assert import_supplements(db, tmp_path)['industry'] == receipt['rows'] == 3
        assert not list(as_of(db, 'industry', _CAPTURE - timedelta(seconds=1)))
        eu, = [r for r in as_of(db, 'industry', _CAPTURE) if r['unit'] == 'EUR']
        assert eu['value'] == Decimal('109')
        assert eu['series'] == 'EU27_IMPORT_KR_8542_M'
        assert eu['observation_date'] == '2024-12-31'


@pytest.mark.parametrize('old,new', [
    (',1,', ',2,'), ('KR', 'JP'), ('EU27_2020', 'FR'), ('VALUE_IN_EUROS', 'QUANTITY_IN_100KG'),
    ('109', '-7'), ('2024-12', '2025-05'), ('109', '1e999'), ('OBS_VALUE', 'product'),
])
def test_invalid_mirror_series_prevents_publication(tmp_path, old, new):
    _save(tmp_path, '202412', 840)
    (tmp_path / 'eurostat.csv').write_text(_EU.replace(old, new))
    with pytest.raises(ValueError):
        convert(tmp_path, tmp_path, _CAPTURE)
    assert not (tmp_path / 'industry.csv').exists()
