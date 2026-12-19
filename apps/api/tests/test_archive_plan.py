from datetime import date
import hashlib

import numpy as np
import pytest

from app.krx_archive.plan import build_plan, main


def panel(root):
    (root / 'universe.csv').write_text('symbol,market,stock\n069500,KOSPI,False\n229200,KOSPI,False\n')
    dates = np.array(['2010-01-06', '2010-01-07', '2010-01-08', '2010-01-11', '2010-01-12'])
    prices = np.array([[10, 11, np.nan, 13, np.nan], [np.nan, 12, 13, 14, np.nan]], dtype='f4')
    values = np.stack([prices] * 5).view('u4')
    raw = np.diff(values, axis=2, prepend=np.zeros((5, 2, 1), dtype='u4'))
    np.savez(root / 'raw-local.npz', panel=raw, dates=dates)
    (root / 'SHA256.inputs').write_text(''.join(
        f'{hashlib.sha256((root / name).read_bytes()).hexdigest()} {name}\n'
        for name in ['universe.csv', 'raw-local.npz']))


def test_verified_panel_coalesces_etf_holes_by_day_and_excludes_prelisting(tmp_path):
    panel(tmp_path)
    plan = build_plan(tmp_path, date(2010, 1, 6), ['069500', '229200'])
    assert plan[:3] == [('2010-01-07', 'etf', 'overlap', '{"069500": 11, "229200": 12}'),
                        ('2010-01-12', 'etf', 'missing', ''), ('2010-01-08', 'etf', 'missing', '')]
    assert {d for d, m, why, _ in plan if why == 'extension'} == {'2010-01-04', '2010-01-05'}
    assert len(plan) == len(set((d, m) for d, m, _, _ in plan)) == 13
    with pytest.raises(ValueError):
        build_plan(tmp_path, date(2010, 1, 6), ['999999'])
    (tmp_path / 'universe.csv').write_text('changed')
    with pytest.raises(ValueError, match='digest'):
        build_plan(tmp_path, date(2010, 1, 6), ['069500'])


@pytest.mark.parametrize('filename, message', [
    ('plan.csv', 'already exists'),
    ('missing/plan.csv', 'cannot write'),
])
def test_plan_cli_reports_output_errors_without_overwriting(tmp_path, capsys, filename, message):
    panel(tmp_path)
    output = tmp_path / 'plan.csv'
    output.write_text('preserve me')
    with pytest.raises(SystemExit) as error:
        main(['--replay', str(tmp_path), '--covered-from', '2010-01-06',
              '--etf', '069500', '--output', str(tmp_path / filename)])
    assert error.value.code == 2
    assert message in capsys.readouterr().err
    assert output.read_text() == 'preserve me'


def test_plan_cli_reports_invalid_replay_before_creating_output(tmp_path, capsys):
    panel(tmp_path)
    (tmp_path / 'universe.csv').write_text('changed')
    output = tmp_path / 'plan.csv'
    with pytest.raises(SystemExit) as error:
        main(['--replay', str(tmp_path), '--covered-from', '2010-01-06',
              '--etf', '069500', '--output', str(output)])
    assert error.value.code == 2
    assert 'replay digest mismatch' in capsys.readouterr().err
    assert not output.exists()
