from datetime import date
import hashlib

import numpy as np
import pytest

from app.krx_archive.plan import build_plan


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
