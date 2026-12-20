from contextlib import closing
from datetime import date
import sqlite3

import numpy as np
import pytest

from app.krx_archive import evidence_replay
from app.krx_archive.flow import _schema


def _flow(path, days):
    with closing(sqlite3.connect(path)) as db:
        _schema(db)
        for day in days:
            for i in range(24):
                code = f'{i:06}'
                key = (day, 'KOSPI', code, code, 'pykrx', day + 'T20:10:00+09:00', day)
                for group, net in [('외국인', i), ('기관합계', -i)]:
                    db.execute('INSERT INTO flow_investors VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                               (*key, group, 100, 100 + net, net, 1000, 1000 + net, net))
                db.execute('INSERT INTO flow_shorts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                           (*key, i, 100, i, i * 10, 1000, i))
        db.commit()


def test_only_published_matching_symbol_and_market_flow_is_available(tmp_path):
    path = tmp_path / 'flow.sqlite3'
    _flow(path, ['2026-12-18'])
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE flow_investors SET available_date='2026-12-22' WHERE symbol='000000'")
        db.execute("UPDATE flow_shorts SET market='KOSDAQ' WHERE symbol='000001'")
        db.execute("UPDATE flow_shorts SET total_volume=0 WHERE symbol='000002'")
        db.execute("UPDATE flow_investors SET source='kis_open_api' WHERE symbol='000003'")
        db.execute("UPDATE flow_investors SET captured_at='2026-12-21T04:00:00+09:00' WHERE symbol='000004'")
        db.commit()
    rows = evidence_replay.flow_as_of(path, date(2026, 12, 18), date(2026, 12, 21))
    assert len(rows) == 19
    np.testing.assert_allclose(rows['000005'], [.05, -.05, .05])


def test_use_only_latest_known_consolidated_operating_profit(tmp_path):
    from tests.test_archive_earnings import filings

    filings(tmp_path, {}, dict(day='2026-03-05', seen='2026-03-09', amended=True, current='-120'),
            dict(day='2026-03-07', fs='OFS', current='300'))
    assert evidence_replay.income_as_of(tmp_path, date(2026, 3, 9)) == {'005930': 20 / 220}
    assert evidence_replay.income_as_of(tmp_path, date(2026, 3, 10)) == {'005930': -1}
    assert not evidence_replay.income_as_of(tmp_path, date(2026, 12, 1))


def _panel(root, n):
    from tests.test_archive_replay_models import _sample, _seal

    days = _sample(root, n=n)
    universe = root / 'universe.csv'
    universe.write_text(universe.read_text().replace('symbol,stock', 'symbol,stock,market')
                        .replace('True', 'True,KOSPI'))
    _seal(root)
    return days


def test_no_usable_history_is_reported_and_open_or_untrusted_archives_refused(tmp_path):
    start = date.fromisoformat(_panel(tmp_path, 78)[60])
    _flow(tmp_path / 'flow.sqlite3', [])
    (tmp_path / 'filings.sqlite3').touch()
    result = evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, start=start)
    assert result['status'] == 'insufficient_history' and not result['comparison']
    (tmp_path / 'flow.sqlite3-wal').symlink_to(tmp_path / 'moved')
    with pytest.raises(ValueError, match='closed'):
        evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, start=start)


def test_comparison_uses_same_observed_rows_and_only_completed_targets(tmp_path, monkeypatch):
    days = _panel(tmp_path, 128)
    _flow(tmp_path / 'flow.sqlite3', days[60::5])
    monkeypatch.setattr(evidence_replay, 'income_as_of',
                        lambda root, entry: {f'{i:06}': i / 30 for i in range(22)})
    (tmp_path / 'filings.sqlite3').touch()
    result = evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, start=date.fromisoformat(days[60]))
    assert result['status'] == 'research_only'
    for p in result['periods']:
        assert p['last_training_exit'] <= p['signal'] < p['entry'] < p['exit']
        assert p['eligible'] == 22
        assert set(p['baskets']) == {'liquidity', 'price', 'price_flow', 'price_flow_income'}
        assert len({b['net'] for b in p['baskets'].values()}) == 1
        assert p['baskets']['price']['net'] < 0
    assert len(result['periods']) == 5
    assert result['periods'][0]['signal'] == days[100]


def test_raw_panel_never_splices_old_prices_or_replaces_missing_market(tmp_path):
    from app.krx_archive.replay_models import Panel

    path = tmp_path / 'historical_prices.sqlite3'
    with closing(sqlite3.connect(path)) as db:
        db.execute('CREATE TABLE prices(day,series,market,symbol,open,close,volume,usable)')
        db.executemany("INSERT INTO prices VALUES (?, 'stock', ?, ?, 15,16,20,1)", [
            ('2026-07-22', 'KOSPI', '005930'), ('2026-07-22', 'KOSDAQ', '000001'),
            ('2026-07-23', 'KOSPI', '005930'), ('2026-07-23', 'KOSDAQ', '000002'),
            ('2026-07-24', 'KOSPI', '005930')])
        db.commit()
    days = [date(2026, 7, d) for d in range(22, 25)]
    panel = evidence_replay.raw_panel(path, days, {'005930': 'KOSPI', '000001': 'KOSPI'})
    assert isinstance(panel, Panel)
    assert panel.codes.tolist() == ['005930', '000001']
    assert panel.close[1, 0] == 16
    assert np.isnan(panel.close[:, 1]).all() and np.isnan(panel.close[2]).all()
    assert np.isnan(panel.opened[2]).all()


def test_daily_forecast_is_frozen_before_its_return_and_gaps_stay_unfilled(tmp_path, monkeypatch):
    from tests.test_archive_replay_models import _seal

    days = _panel(tmp_path, 92)
    _flow(tmp_path / 'flow.sqlite3', days[60:])
    monkeypatch.setattr(evidence_replay, 'income_as_of',
                        lambda root, entry: {f'{i:06}': i / 24 for i in range(24)})
    (tmp_path / 'filings.sqlite3').touch()

    def run():
        return evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, start=date.fromisoformat(days[60]), horizon=1)

    first = run()['periods'][0]
    assert first['entry'] == first['exit'] == days[85]
    with np.load(tmp_path / 'raw-local.npz') as data:
        prices = np.cumsum(data['panel'], axis=2, dtype='u4').view('f4')
    prices[3, 0, 85] = 0
    prices[0, 1, 85] = 0
    bits = prices.view('u4')
    np.savez(tmp_path / 'raw-local.npz', dates=days,
             panel=np.diff(bits, axis=2, prepend=np.zeros_like(bits[:, :, :1])))
    _seal(tmp_path)
    updated = run()['periods'][0]
    for name, lot in updated['baskets'].items():
        assert lot['symbols'] == first['baskets'][name]['symbols']
        assert lot['entry_count'] == 14 and lot['unresolved'] == 1
        assert lot['net'] < -.06


def test_missing_raw_quotes_cannot_contribute_an_apparent_session(tmp_path):
    days = _panel(tmp_path, 80)
    _flow(tmp_path / 'flow.sqlite3', [])
    (tmp_path / 'filings.sqlite3').touch()
    with closing(sqlite3.connect(tmp_path / 'historical_prices.sqlite3')) as db:
        db.execute('CREATE TABLE prices(day,series,market,symbol,open,close,volume,usable)')
        db.executemany("INSERT INTO prices VALUES (?, 'stock', ?, ?, 12, ?, ?, 1)", [
            (days[60], 'KOSPI', '000000', 12, None), (days[60], 'KOSDAQ', '000001', None, 48)])
        db.commit()
    r = evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, raw=tmp_path, start=date.fromisoformat(days[60]))
    assert r['status'] == 'insufficient_history' and r['skipped'] == {'no_raw_observations': 1}


def test_final_investors_and_shorts_have_different_seoul_release_floors(tmp_path):
    path = tmp_path / 'flow.sqlite3'
    _flow(path, ['2026-12-18'])
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE flow_investors SET captured_at='2026-12-18T10:59:59Z' WHERE symbol='000000'")
        db.execute("UPDATE flow_shorts SET captured_at='2026-12-18T11:09:59Z' WHERE symbol='000001'")
        db.execute("UPDATE flow_investors SET captured_at='2026-12-18T11:00:00Z' WHERE symbol='000002'")
        db.execute("UPDATE flow_shorts SET captured_at='bad' WHERE symbol='000003'")
        db.execute("UPDATE flow_shorts SET captured_at='2026-12-19T01:10:00+09:00' WHERE symbol='000004'")
        db.execute("UPDATE flow_shorts SET captured_at='2026-12-17T21:00:00+09:00' WHERE symbol='000005'")
        db.commit()
    rows = evidence_replay.flow_as_of(path, date(2026, 12, 18), date(2026, 12, 21))
    assert set(rows) == {f'{i:06}' for i in range(24)} - {'000000', '000001', '000003', '000005'}


def test_cost_comparison_requires_forecast_above_cost_and_keeps_unfilled_slots_in_cash(tmp_path, monkeypatch):
    days = _panel(tmp_path, 87)
    _flow(tmp_path / 'flow.sqlite3', days[60:])
    (tmp_path / 'filings.sqlite3').touch()
    monkeypatch.setattr(evidence_replay, 'income_as_of',
                        lambda root, entry: {f'{i:06}': i / 24 for i in range(24)})
    m = evidence_replay.models
    cost = m.round_trip_multiplier(15)
    threshold = 1 / cost - 1
    forecast = np.full((24, 1), threshold)
    forecast[:2] += .005
    monkeypatch.setattr(m, '_predict', lambda training, x: forecast)
    result = evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, start=date.fromisoformat(days[60]),
                                      horizon=1, compare_costs=True)
    period = result['periods'][0]
    assert period['baskets']['price']['entry_count'] == 15
    limited = period['cost_baskets']['price']
    assert limited['symbols'] == ['000000', '000001']
    assert limited['entry_count'] == 2
    assert limited['net'] == pytest.approx(2 * (cost - 1) / 15)
    assert period['cost_baskets']['liquidity']['entry_count'] == 2
    assert (1 + result['break_even_return']) * cost == pytest.approx(1.)
    assert result['cost_comparison']['price']['entries'] == 4
    assert result['cost_comparison']['price']['net']['total_return'] == pytest.approx((1 + limited['net'])**2 - 1)
    forecast[:] = threshold
    result = evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, start=date.fromisoformat(days[60]),
                                      horizon=1, compare_costs=True)
    assert all(b['entry_count'] == 0 and b['net'] == 0 for b in result['periods'][0]['cost_baskets'].values())
    for row in result['cost_comparison'].values():
        assert row['proposed'] == row['entries'] == row['active_periods'] == 0
        assert row['net']['total_return'] == 0


def test_cost_comparison_without_periods_is_not_a_zero_return(tmp_path):
    days = _panel(tmp_path, 68)
    _flow(tmp_path / 'flow.sqlite3', [])
    (tmp_path / 'filings.sqlite3').touch()
    result = evidence_replay.evaluate(tmp_path, tmp_path, tmp_path, start=date.fromisoformat(days[60]),
                                      horizon=1, compare_costs=True)
    assert result['status'] == 'insufficient_history'
    assert result['cost_comparison'] == {}
