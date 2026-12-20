from datetime import date
import hashlib

import numpy as np
import pytest

from app.krx_archive.sessions import trading_days


def _seal(root):
    files = ('raw-local.npz', 'universe.csv', 'sector.npz', 'sector.csv')
    (root / 'SHA256.inputs').write_text(''.join(
        f'{hashlib.sha256((root / name).read_bytes()).hexdigest()} {name}\n' for name in files
    ))


def _sample(root, n=750):
    days = np.array([str(d) for d in trading_days(date(2014, 1, 2), date(2017, 12, 28))[:n]])
    prices = np.full((24, n), 10_000, dtype='f4')
    volumes = np.full_like(prices, 1_000_000)
    bits = np.stack((prices, prices, prices, prices, volumes)).view('u4')
    panel = np.diff(bits, axis=2, prepend=np.zeros_like(bits[:, :, :1]))
    np.savez(root / 'raw-local.npz', dates=days, panel=panel)
    (root / 'universe.csv').write_text('symbol,stock\n' + ''.join(f'{i:06},True\n' for i in range(24)))
    sectors = prices[:6].T
    np.savez(root / 'sector.npz', d=days, o=sectors, mark=sectors,
             ok=sectors > 0, dv=sectors * 1e6)
    (root / 'sector.csv').write_text('symbol\n' + ''.join(f'{i:06}\n' for i in range(100, 106)))
    _seal(root)
    return days


def test_replay_rejects_unsealed_prices_and_short_history(tmp_path):
    from app.krx_archive.replay_models import replay
    _sample(tmp_path, 200)
    assert replay(tmp_path)['status'] == 'insufficient_history'
    (tmp_path / 'sector.csv').write_text('changed')
    with pytest.raises(ValueError, match='digest'):
        replay(tmp_path)


def test_constant_prices_charge_two_sides_and_half_exposure(tmp_path):
    from app.krx_archive.replay_models import replay
    _sample(tmp_path)
    result = replay(tmp_path, start=date(2014, 1, 2), slippage_bps=0)
    assert result['status'] == 'research_only'
    period = result['periods'][0]
    assert period['last_training_exit'] <= period['as_of'] < period['enter'] < period['exit']
    assert period['stocks']['entry_count'] == 15
    assert period['sectors']['entry_count'] == 3
    assert period['stocks']['net'] == pytest.approx(.99796654028 / 1.00003505814 - 1)
    assert period['forecast']['market_up'] == pytest.approx(0)
    assert period['forecast']['downside_mean'] == pytest.approx(0)
    assert period['combined'] == pytest.approx(period['stocks']['net'] / 2)
    assert result['comparison']['matched_periods'] == len(result['periods'])


def test_future_prices_cannot_rewrite_prior_predictions_or_replace_failed_lots(tmp_path):
    from app.krx_archive.replay_models import replay
    days = _sample(tmp_path)
    start = date(2014, 1, 2)
    original = replay(tmp_path, start=start)['periods'][0]
    entry = days.tolist().index(original['enter'])
    exit_day = days.tolist().index(original['exit'])
    with np.load(tmp_path / 'raw-local.npz') as data:
        prices = data['panel'].cumsum(axis=2, dtype='u4').view('f4')
    # A missing buy, an unresolved sale and a gap in the path must not redraw the basket.
    prices[0, 0, entry] = np.nan
    prices[0, 1, exit_day] = np.nan
    prices[:, 2, entry + 3] = np.nan
    prices[:, 3:, entry:] *= 1.2
    bits = np.diff(prices.view('u4'), axis=2, prepend=np.zeros_like(prices[:, :, :1], dtype='u4'))
    np.savez(tmp_path / 'raw-local.npz', panel=bits, dates=days)
    _seal(tmp_path)
    changed = replay(tmp_path, start=start)['periods'][0]
    assert original['forecast'] == changed['forecast']
    assert original['stocks']['symbols'] == changed['stocks']['symbols']
    assert changed['stocks']['entry_count'] == 14
    assert changed['stocks']['unresolved'] == 2
    assert changed['stocks']['net_if_recovered'] - changed['stocks']['net'] == pytest.approx(2 / 15)
    assert changed['validation']['stock_known'] == 21


def test_validation_reports_uncertainty_and_avoids_using_partial_etf_periods(tmp_path):
    from app.krx_archive.replay_models import replay
    days = _sample(tmp_path)
    p = tmp_path / 'sector.npz'
    with np.load(p) as sector:
        shorter = {key: sector[key][:-45] for key in sector}
    np.savez(p, **shorter)
    _seal(tmp_path)
    out = replay(tmp_path, start=date(2014, 1, 2))
    assert out['periods'][-1]['combined'] is None
    matched = [p for p in out['periods'] if p['combined'] is not None]
    assert matched and all(p['exit'] <= days[-46] for p in matched)
    assert out['comparison']['matched_periods'] < len(out['periods'])
    assert out['comparison']['excess_mean_ci95'] is None
    assert out['comparison']['stock_valid_periods'] == len(out['periods'])
    assert out['comparison']['stock_diagnostics']['downside_brier'] == pytest.approx(0)
    assert out['comparison']['stock_diagnostics']['return_mae'] == pytest.approx([0, 0, 0])
    assert out['comparison']['stock_diagnostics']['worst_close_mae'] == 0


def test_model_dates_are_verified_sessions(tmp_path):
    from app.krx_archive.replay_models import replay
    _sample(tmp_path)
    p = tmp_path / 'raw-local.npz'
    with np.load(p) as src:
        dates = src['dates']
        dates[15] = dates[14]
        np.savez(p, dates=dates, panel=src['panel'])
    _seal(tmp_path)
    with pytest.raises(ValueError, match='axes'):
        replay(tmp_path)


def test_sector_samples_need_valid_marks_and_opens(tmp_path):
    from app.krx_archive.replay_models import replay
    _sample(tmp_path)
    path = tmp_path / 'sector.npz'
    with np.load(path) as src:
        data = dict(src)
    data['o'][:] = 0
    np.savez(path, **data)
    _seal(tmp_path)
    report = replay(tmp_path, start=date(2014, 1, 2))
    assert report['status'] == 'insufficient_history'
    assert not report['comparison']['matched_periods']


def test_last_sealed_close_has_separate_advisory_evidence_without_future_labels(tmp_path):
    from app.krx_archive.replay_models import replay

    days = _sample(tmp_path)
    period = replay(tmp_path, start=date(2014, 1, 2))
    assert 'latest_risk' not in period
    assert 'downside_only' in period['comparison']['exploratory']
    result = replay(tmp_path, start=date(2014, 1, 2), latest_risk=True)
    latest = result['latest_risk']
    assert latest['advisory_only'] is True
    assert latest['as_of'] == days[-1]
    assert latest['last_training_exit'] <= latest['as_of']
    assert latest['horizon_sessions'] == 20
    assert latest['training_samples'] == 24 * latest['training_periods']
    assert len(latest['symbols']) == 24
    assert latest['symbols']['000001']['downside_score'] == pytest.approx(0)
    assert result['periods'] == period['periods']


def test_invalid_terminal_bars_cannot_settle_a_paper_position(tmp_path):
    from app.krx_archive.replay_models import replay
    days = _sample(tmp_path)
    start = date(2014, 1, 2)
    period = replay(tmp_path, start=start)['periods'][0]
    end = days.tolist().index(period['exit'])
    path = tmp_path / 'raw-local.npz'
    with np.load(path) as src:
        values = src['panel'].cumsum(axis=2, dtype='u4').view('f4')
    values[4, 0, end] = 0
    values[0, 0, end] = 12000
    bits = values.view('u4')
    np.savez(path, dates=days, panel=np.diff(bits, axis=2, prepend=np.zeros_like(bits[:, :, :1])))
    path = tmp_path / 'sector.npz'
    with np.load(path) as src:
        funds = dict(src)
    funds['ok'][end, 0] = False
    np.savez(path, **funds)
    _seal(tmp_path)
    changed = replay(tmp_path, start=start)['periods'][0]
    assert changed['stocks']['symbols'] == period['stocks']['symbols']
    assert changed['validation']['stock_known'] == 23
    assert changed['stocks']['unresolved'] == changed['sectors']['unresolved'] == 1
    funds['ok'][end - 4] = False
    np.savez(path, **funds)
    _seal(tmp_path)
    report = replay(tmp_path, start=start)
    assert report['comparison']['unscorable_periods'] == 1
    assert report['periods'][0]['sectors']['unresolved'] == 3
    assert report['comparison']['matched_periods'] == sum(
        p['combined'] is not None for p in report['periods']
    ) - 1


def test_legacy_test_symbols_never_enter_research_baskets(tmp_path):
    from app.krx_archive.replay_models import replay
    _sample(tmp_path)
    p = tmp_path / 'universe.csv'
    p.write_text(p.read_text().replace('000000', 'AB1234').replace('000001', '0001A0'))
    _seal(tmp_path)
    result = replay(tmp_path, start=date(2014, 1, 2), latest_risk=True)
    assert result['excluded_stock_codes'] == 1
    assert all('AB1234' not in p['stocks']['symbols'] for p in result['periods'])
    assert '0001A0' in result['latest_risk']['symbols']


def _seal_fsc(root, lines):
    path = root / 'sector-fsc.csv'
    path.write_text('basDt,srtnCd,isinCd,mkp,hipr,lopr,clpr,trqu,trPrc,nav,vs,fltRt\n' + ''.join(lines))
    files = ('raw-local.npz', 'universe.csv', 'sector.csv', path.name)
    (root / 'SHA256.inputs').write_text(''.join(
        f'{hashlib.sha256((root / name).read_bytes()).hexdigest()} {name}\n' for name in files
    ))


def test_fsc_replay_uses_reported_value_and_exchange_base_with_release_lag(tmp_path):
    from app.krx_archive.replay_models import replay, round_trip_multiplier

    days = _sample(tmp_path)
    codes = ['102110', '100001', '100002', '100003', '100004']
    (tmp_path / 'sector.csv').write_text('symbol\n' + ''.join(f'{s}\n' for s in codes))
    (tmp_path / 'sector.npz').unlink()
    lines = []
    for i, day in enumerate(days):
        # A 10% ex-date reset with flat exchange returns. Raw C*V would drop below
        # the 500m cutoff and would give different liquidity winners.
        px = 10000 if i < 636 else 9000
        for j, code in enumerate(codes):
            value = 800000000 - 10000000 * j
            lines.append(f'{day.replace("-", "")},{code},KR7{code}001,{px},15000,8000,'
                         f'{px},55000,{value},{px},0,0\n')
    _seal_fsc(tmp_path, lines)
    report = replay(tmp_path, start=date(2014, 1, 2), slippage_bps=0)
    assert report['sector_basis'] == 'fsc_reference_change'
    p = next(p for p in report['periods'] if p['enter'] < days[636] < p['exit'])
    assert p['liquid_sectors']['symbols'] == codes[1:4]
    assert p['liquid_sectors']['net'] == pytest.approx(round_trip_multiplier(0) - 1)
    t = days.tolist().index(p['as_of'])
    assert p['sector_features_through'] == days[t - 1]
    assert p['last_sector_training_exit'] == days[t - 21]
    assert p['last_sector_training_exit'] < p['as_of']
    # A print from decision day has not been released. It must not change the basket.
    lines[t * len(codes) + 1] = lines[t * len(codes) + 1].replace('10000,55000,790000000,10000,0,0',
                                                              '14000,55000,790000000,14000,4000,40')
    _seal_fsc(tmp_path, lines)
    later = replay(tmp_path, start=date(2014, 1, 2), slippage_bps=0)
    same = next(q for q in later['periods'] if q['as_of'] == p['as_of'])
    assert same['liquid_sectors']['symbols'] == p['liquid_sectors']['symbols']


@pytest.mark.parametrize('invalid', ['duplicate', 'identity', 'weekend', 'value', 'both', 'digest'])
def test_invalid_fsc_never_falls_back_to_legacy(tmp_path, invalid):
    from app.krx_archive.replay_models import replay

    _sample(tmp_path, 200)
    (tmp_path / 'sector.csv').write_text('symbol\n069500\n')
    line = '20140102,069500,KR7069500007,9000,10000,9000,10000,30,275000,9999,0,0\n'
    extra = {
        'duplicate': line,
        'identity': line.replace('0102,', '0103,').replace('0007,', '0008,'),
        'weekend': line.replace('0102,', '0104,'),
        'value': line.replace('0102,', '0103,').replace('275000', '0'),
    }
    _seal_fsc(tmp_path, [line, extra.get(invalid, '')])
    if invalid == 'both':
        with (tmp_path / 'SHA256.inputs').open('a') as stream:
            stream.write('conflicting sector.npz\n')
    if invalid == 'digest':
        (tmp_path / 'sector-fsc.csv').write_text('altered')
    with pytest.raises(ValueError, match='ambiguous|non-session|invalid FSC|digest'):
        replay(tmp_path)


def test_exchange_chain_restarts_at_first_print_after_gap(tmp_path):
    from app.krx_archive.replay_models import _fsc_prices
    _sample(tmp_path, 200)

    _seal_fsc(tmp_path, [
        f'{day},069500,KR7069500007,{px},{px},{px},{px},100,1000000,{px},0,0.00\n'
        for day, px in [('20140102', 10000), ('20140103', 9000), ('20140107', 8500)]
    ])
    days, opened, close, *_ = _fsc_prices(tmp_path / 'sector-fsc.csv', np.array(['069500']))
    assert days[2] == date(2014, 1, 6)
    for series in (opened, close):
        np.testing.assert_allclose(series[:, 0], [10000, 10000, np.nan, 8500])
