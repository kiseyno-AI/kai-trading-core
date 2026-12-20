"""Offline, research-only rolling forecasts and non-overlapping KRX paper baskets."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np

from app.market.symbol_codes import is_canonical_krx_short_code

from .daily_fsc import validate_and_enrich_etf
from .sessions import trading_days

_QUARANTINED_SESSION = date(2026, 7, 23)


@dataclass
class Panel:
    codes: np.ndarray
    opened: np.ndarray
    close: np.ndarray
    turnover: np.ndarray
    raw_close: np.ndarray | None = None
    release_lag: int = 0


def _symbols(path, *, stocks=False):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        rows = list(csv.DictReader(stream))
    symbols = [r['symbol'] for r in rows]
    if (len(set(symbols)) != len(symbols) or not symbols
            or any(not s or s != s.strip() for s in symbols)
            or (not stocks and not all(map(is_canonical_krx_short_code, symbols)))):
        raise ValueError('invalid replay symbols')
    if stocks and any(r['stock'] not in ('True', 'False') for r in rows):
        raise ValueError('invalid security type')
    return np.array(symbols), np.array([r.get('stock') == 'True' for r in rows])


def _fsc_prices(path: Path, funds: np.ndarray):
    """One exchange series per ISIN. Carry no observation across a missing session."""
    by_code = {code: i for i, code in enumerate(funds)}
    identities: dict[str, str] = {}
    records = {}
    with path.open(encoding='utf-8-sig', newline='') as stream:
        for row in csv.DictReader(stream):
            if not validate_and_enrich_etf(row):
                raise ValueError('invalid FSC ETF quote')
            if not (row.get('basDt') and len(row['basDt']) == 8 and row['basDt'].isascii() and row['basDt'].isdigit()):
                raise ValueError('invalid FSC session')
            day = date.fromisoformat(row['basDt'])
            code = row['srtnCd']
            if (code not in by_code or (day, code) in records
                    or identities.setdefault(code, row['isinCd']) != row['isinCd']):
                raise ValueError('ambiguous FSC ETF series')
            records[day, code] = (int(row['mkp']), int(row['clpr']), row['base_price_krw'], int(row['trPrc']))
    if not records or identities.keys() != by_code.keys():
        raise ValueError('incomplete FSC ETF universe')
    dates = sorted({day for day, code in records})
    days = trading_days(dates[0], dates[-1])
    ix = {d: i for i, d in enumerate(days)}
    prices = np.full((len(days), len(funds), 4), np.nan)
    for (day, code), values in records.items():
        if day not in ix:
            raise ValueError('non-session FSC quote')
        if day != _QUARANTINED_SESSION:
            prices[ix[day], by_code[code]] = values
    opened, close, base, value = prices.transpose(2, 0, 1)
    # Forward chain. Today's adjusted close / yesterday's adjusted close
    # equals today's raw close / exchange base, including ex-distribution days.
    scale = np.ones_like(close)
    with np.errstate(over='raise', under='raise'):
        for i in range(1, len(days)):
            # Leave scale at one on either side of a hole. No assumed reset across it.
            continuous = np.isfinite(close[i - 1]) & np.isfinite(base[i])
            np.divide(close[i - 1] * scale[i - 1], base[i], out=scale[i], where=continuous)
    return days, opened * scale, close * scale, np.isfinite(close), value, close


def _load(root: Path):
    manifest = {}
    for line in (root / 'SHA256.inputs').read_text().splitlines():
        digest, name = line.split()
        if name in manifest:
            raise ValueError('duplicate manifest entry')
        manifest[name] = digest
    fsc = 'sector-fsc.csv' in manifest
    if fsc and 'sector.npz' in manifest:
        raise ValueError('ambiguous sealed sector sources')
    names = ('universe.csv', 'raw-local.npz', 'sector.csv', 'sector-fsc.csv' if fsc else 'sector.npz')
    for name in names:
        path = root / name
        if path.is_symlink() or not path.is_file():
            raise ValueError('expected a local replay file')
        with path.open('rb') as stream:
            if hashlib.file_digest(stream, 'sha256').hexdigest() != manifest.get(name):
                raise ValueError('replay digest mismatch')

    codes, stock = _symbols(root / 'universe.csv', stocks=True)
    canonical = np.array([is_canonical_krx_short_code(code) for code in codes])
    excluded = int((stock & ~canonical).sum())
    stock &= canonical
    with np.load(root / 'raw-local.npz', allow_pickle=False) as src:
        dates = [date.fromisoformat(str(d)) for d in src['dates']]
        bits = src['panel']
    if (not dates or dates[-1] >= datetime.now(ZoneInfo('Asia/Seoul')).date()
            or dates != trading_days(dates[0], dates[-1])
            or bits.shape != (5, len(codes), len(dates)) or bits.dtype != 'u4'):
        raise ValueError('invalid replay axes')
    np.cumsum(bits, axis=2, dtype='u4', out=bits)
    o, h, low, c, v = bits.view('f4').transpose(0, 2, 1)[:, :, stock]
    ok = ((o > 0) & (c > 0) & (low > 0) & (v > 0) & np.isfinite(v) & np.isfinite(h)
          & (h >= np.maximum(o, c) * .999) & (low <= np.minimum(o, c) * 1.001) & (h >= low))
    # Preserve elapsed sessions, including the quarantined day, without using the bad observations.
    if _QUARANTINED_SESSION in dates:
        bad = dates.index(_QUARANTINED_SESSION)
        ok[bad] = False
        o[bad] = np.nan
    c[~ok] = np.nan
    stocks = Panel(codes[stock], o, c, c * v)
    funds, _ = _symbols(root / 'sector.csv')
    raw_close = None
    if fsc:
        days, o, c, ok, dv, raw_close = _fsc_prices(root / 'sector-fsc.csv', funds)
    else:
        with np.load(root / 'sector.npz', allow_pickle=False) as src:
            days = [date.fromisoformat(str(d)) for d in src['d']]
            o, c, ok, dv = (src[key] for key in ('o', 'mark', 'ok', 'dv'))
    if (not days or days != trading_days(days[0], days[-1])
            or dates[0] > days[0] or dates[-1] < days[-1] or ok.dtype != bool
            or any(a.shape != (len(days), len(funds)) for a in (o, c, ok, dv))):
        raise ValueError('invalid sector axes')
    benchmarks = ['069500', '102110', '229200'] if fsc else ['069500', '229200']
    industries = ~np.isin(funds, benchmarks)
    if set(funds[industries]) & set(stocks.codes):
        raise ValueError('stock and sector samples overlap')
    valid = (ok & (c > 0) & (o > 0) & (dv > 0)
             & np.isfinite(dv) & np.isfinite(c) & np.isfinite(o))
    if _QUARANTINED_SESSION in days:
        bad = days.index(_QUARANTINED_SESSION)
        valid[bad] = False
        o[bad] = np.nan
    sectors = Panel(funds[industries], o[:, industries],
                    np.where(valid, c, np.nan)[:, industries], dv[:, industries],
                    raw_close=None if raw_close is None else raw_close[:, industries],
                    release_lag=1 if fsc else 0)
    return dates, stocks, sectors, dates.index(days[0]), {n: manifest[n] for n in names}, excluded


# One signal every 21 sessions. The purchase and the three exit auctions are
# strictly after that close. The last label can mature on the next signal day.
_STEP = 21
_HISTORY = 36
_MIN_FIT = 24


@dataclass
class Sample:
    codes: np.ndarray
    features: np.ndarray
    entered: np.ndarray
    outcomes: np.ndarray
    training: np.ndarray


def _features(panel: Panel, t: int, *, sectors=False):
    if t < 60 or t >= len(panel.close):
        return None
    prices = panel.close[t - 60:t + 1]
    turnover = panel.turnover[t - 19:t + 1]
    liquid = np.median(turnover, axis=0)
    returns = prices[1:] / prices[:-1] - 1
    quote = prices[-1] if panel.raw_close is None else panel.raw_close[t]
    usable = (np.isfinite(prices).all(axis=0) & (np.abs(returns) <= .305).all(axis=0)
              & np.isfinite(liquid) & (liquid >= (5e8 if sectors else 2e9))
              & (quote >= 1000))
    if usable.sum() < (3 if sectors else 15):
        return None
    p: np.ndarray = prices[:, usable].astype(float)
    daily = returns[:, usable].astype(float)
    x = np.column_stack((p[-1] / p[-6] - 1, p[-1] / p[-21] - 1,
                         p[-1] / p[0] - 1, daily.std(axis=0),
                         p[-1] / p.max(axis=0) - 1, np.log(liquid[usable])))
    return usable, p[-1], x


def _sample(panel: Panel, t: int, *, sectors=False):
    if t + _STEP >= len(panel.close):
        return None
    signal = _features(panel, t - panel.release_lag, sectors=sectors)
    if signal is None:
        return None
    usable, _, x = signal
    close = panel.close[t, usable].astype(float)
    # Restrict the entry check to the open and prior close. Keep subsequent
    # gaps as unresolved outcomes, never as a change to selection eligibility.
    entry = panel.opened[t + 1, usable].astype(float)
    entered = (entry >= close * .695) & (entry < close * 1.295)
    path: np.ndarray = panel.close[t + 1:t + _STEP, usable].astype(float)
    gaps = np.abs(path / np.vstack((close, path[:-1])) - 1) > .305
    uncertain = np.maximum.accumulate(gaps | ~np.isfinite(path), axis=0)
    labels = []
    for horizon in (1, 5, 20):
        exit_price = panel.opened[t + 1 + horizon, usable]
        prior = path[horizon - 1]
        valid_exit = np.isfinite(panel.close[t + 1 + horizon, usable])
        resolved = (entered & valid_exit & ~uncertain[horizon - 1]
                    & (exit_price > prior * .705) & (exit_price <= prior * 1.305))
        labels.append(np.where(resolved, exit_price / np.where(entered, entry, 1) - 1, np.nan))
    downside = (path.min(axis=0) <= .9 * entry).astype(float)
    worst = np.minimum(path.min(axis=0) / np.where(entered, entry, 1) - 1, 0.)
    outcomes = np.column_stack((*labels, downside, worst))
    return Sample(panel.codes[usable], x, entered, outcomes, np.isfinite(outcomes).all(axis=1))


def _predict(history, features):
    # Learn centering and scaling only from earlier completed observations.
    x = np.vstack([a for a, _ in history])
    y = np.vstack([b for _, b in history])
    mean = x.mean(axis=0)
    scale = x.std(axis=0)
    scale[scale < 1e-8] = 1
    z = (x - mean) / scale
    level = y.mean(axis=0)
    ridge = np.linalg.solve(z.T @ z + .1 * len(z) * np.eye(z.shape[1]), z.T @ (y - level))
    return level + (features - mean) / scale @ ridge


def _basket(sample, score, size, friction):
    return paper_basket(sample.codes, sample.entered, sample.outcomes[:, 2], score, size, friction)


def paper_basket(codes, entry_mask, returns, score, size, friction):
    chosen = np.argsort(-score, kind='stable')[:size]
    entered = entry_mask[chosen]
    outcomes = returns[chosen]
    # Fixed equal cash slots. Stress a missing/locked exit at full loss, with
    # a separate zero-return sensitivity. A missed entry never gets replaced.
    settled = np.isfinite(outcomes)
    net = ((1 + outcomes[settled]) * friction - 1).sum()
    unresolved = int((entered & ~settled).sum())
    return dict(symbols=codes[chosen].tolist(), entry_count=int(entered.sum()),
                unresolved=unresolved, net=float((net - unresolved) / size),
                net_if_recovered=float(net / size))


def _summarize(values):
    curve = np.cumprod(np.r_[1., np.array(values) + 1])
    return dict(total_return=float(curve[-1] - 1),
                period_end_drawdown=float(np.min(curve / np.maximum.accumulate(curve) - 1)))


def _diagnostics(sample, prediction, risk, up, stock_history, market_history):
    known = sample.training
    y = sample.outcomes[known]
    report = {'stock_known': len(y)}
    if len(y) >= 15:
        reference = np.vstack([b for _, b in stock_history[-_HISTORY:]]).mean(axis=0)
        prior = np.mean([v[0] for _, v in market_history[-_HISTORY:]])
        market = int(y[:, 2].mean() > 0)
        report.update(
            market_brier=float((up - market) ** 2),
            market_base_brier=float((prior - market) ** 2),
            downside_brier=float(np.mean((risk[known] - y[:, 3]) ** 2)),
            downside_base_brier=float(np.mean((reference[3] - y[:, 3]) ** 2)),
            worst_close_mae=float(np.mean(np.abs(prediction[known, 4].clip(-1, 0) - y[:, 4]))),
            return_mae=np.abs(prediction[known, :3] - y[:, :3]).mean(axis=0).tolist(),
            zero_return_mae=np.abs(y[:, :3]).mean(axis=0).tolist(),
        )
    return report


def _compare(periods):
    paired = [p for p in periods if p['combined'] is not None]
    matched = [p for p in paired if not p['market_data_gap']]
    diagnostics = [p['validation'] for p in periods if 'market_brier' in p['validation']]
    result = dict(matched_periods=len(matched), stock_valid_periods=len(diagnostics),
                  unscorable_periods=len(paired) - len(matched),
                  excess_mean_ci95=None)
    if diagnostics:
        result['stock_diagnostics'] = {
            k: np.mean([v[k] for v in diagnostics], axis=0).tolist()
            for k in diagnostics[0] if k != 'stock_known'
        }
    if matched:
        for field in ('combined', 'baseline', 'exposure_matched', 'combined_recovered',
                      'exposure_matched_recovered'):
            result[field] = _summarize([p[field] for p in matched])
        for leg in ('stocks', 'liquid_stocks', 'sectors', 'liquid_sectors'):
            result[leg] = _summarize([p[leg]['net'] for p in matched])
        result['first_entry'] = matched[0]['enter']
        result['last_exit'] = matched[-1]['exit']
        sector_errors = [p['sector_validation'] for p in matched if p['sector_validation']]
        if sector_errors:
            result['sector_diagnostics'] = {
                k: float(np.mean([v[k] for v in sector_errors])) for k in sector_errors[0]
            }
        excess = np.array([p['combined'] - p['exposure_matched'] for p in matched])
        result['excess_mean'] = float(excess.mean())
        result['excess_mean_ci95'] = _block_interval(excess)
        # Additional retrospective ablation. No timing overlay or sector sleeve.
        low = np.array([p['downside_only']['net'] for p in matched])
        delta = low - np.array([p['liquid_stocks']['net'] for p in matched])
        result['exploratory'] = dict(
            downside_only=_summarize(low), baseline='liquid_stocks',
            excess_mean=float(delta.mean()), excess_mean_ci95=_block_interval(delta),
            downside_recovered=_summarize([p['downside_only']['net_if_recovered'] for p in matched]),
            liquid_recovered=_summarize([p['liquid_stocks']['net_if_recovered'] for p in matched]),
        )
    return result


def _block_interval(excess):
    if len(excess) < 24:
        return None
    # Circular blocks of three paired observations, conditional on common coverage.
    starts = np.random.default_rng(1220).integers(0, len(excess), (5000, (len(excess) + 2) // 3))
    indices = (starts[:, :, None] + np.arange(3)) % len(excess)
    means = excess[indices.reshape(5000, -1)[:, :len(excess)]].mean(axis=1)
    return np.quantile(means, [.025, .975]).tolist()


def _latest(stocks, dates, history, last_exit):
    window = history[-_HISTORY:]
    evidence = dict(
        as_of=str(dates[-1]), last_training_exit=str(last_exit) if last_exit else None,
        training_samples=sum(len(x) for x, _ in window), training_periods=len(window),
        horizon_sessions=20, advisory_only=True, symbols={}, status='insufficient_history',
        scope='Research only. Uncalibrated, survivor-biased scores for a 10% closing loss '
              'from next open. No execution evidence, position sizing, or trading authority.',
    )
    signal = _features(stocks, len(dates) - 1)
    if signal is not None and len(window) >= _MIN_FIT:
        usable, _, x = signal
        forecast = _predict(window, x)
        evidence['symbols'] = {
            str(code): dict(downside_score=float(row[3].clip(0, 1)),
                            worst_close_return=float(row[4].clip(-1, 0)))
            for code, row in zip(stocks.codes[usable], forecast)
        }
        evidence['status'] = 'research_only'
    return evidence


def round_trip_multiplier(slippage_bps: float) -> float:
    if not 0 <= slippage_bps < 10000:
        raise ValueError('invalid slippage')
    # Replay assumptions fixed by the original audit. Apply the same cost
    # stress to ETFs without inferring a product-specific tax rate.
    slip = slippage_bps / 10000
    return (1 - slip) * .99796654028 / ((1 + slip) * 1.00003505814)


def replay(root: Path, *, start=date(2018, 1, 1), slippage_bps=15., latest_risk=False) -> dict:
    friction = round_trip_multiplier(slippage_bps)
    dates, stocks, sectors, offset, hashes, excluded = _load(root)
    stock_history: list[tuple[np.ndarray, np.ndarray]] = []
    sector_history: list[tuple[int, np.ndarray, np.ndarray]] = []
    market_history: list[tuple[np.ndarray, np.ndarray]] = []
    last_exit = None
    periods = []
    for t in range(60, len(dates) - _STEP, _STEP):
        s = _sample(stocks, t)
        if s is None:
            continue
        fund = _sample(sectors, t - offset, sectors=True)
        breadth = np.mean(s.features[:, 1] > 0)
        market_x = np.r_[np.median(s.features, axis=0), breadth]
        if dates[t] >= start and len(stock_history) >= _MIN_FIT:
            expected = _predict(stock_history[-_HISTORY:], s.features)
            risk = expected[:, 3].clip(0, 1)
            up = float(_predict(market_history[-_HISTORY:], market_x)[0].clip(0, 1))
            exposure = 1. if up >= .5 else .5
            stock_leg = _basket(s, expected[:, 2] - .1 * risk, 15, friction)
            liquid = _basket(s, s.features[:, -1], 15, friction)
            validation = _diagnostics(s, expected, risk, up, stock_history, market_history)
            sector_leg = liquid_fund = baseline = matched = combined = None
            recovered = recovered_reference = sector_validation = None
            # The previous basket may have exited today, before its FSC print is available.
            known = [(end, x, y) for end, x, y in sector_history if end <= t - sectors.release_lag][-_HISTORY:]
            if fund is not None and len(known) >= _MIN_FIT:
                excess = _predict([(x, y) for _, x, y in known], fund.features)[:, 0]
                sector_leg = _basket(fund, excess, 3, friction)
                liquid_fund = _basket(fund, fund.features[:, -1], 3, friction)
                if fund.training.sum() >= 3:
                    realized = fund.outcomes[fund.training, 2]
                    target = realized - realized.mean()
                    sector_validation = dict(mae=float(np.abs(excess[fund.training] - target).mean()),
                                             zero_excess_mae=float(np.abs(target).mean()))
                recovered = exposure * (.75 * stock_leg['net_if_recovered']
                                        + .25 * sector_leg['net_if_recovered'])
                recovered_reference = exposure * (.75 * liquid['net_if_recovered']
                                                  + .25 * liquid_fund['net_if_recovered'])
                baseline = .75 * liquid['net'] + .25 * liquid_fund['net']
                matched = exposure * baseline
                combined = exposure * (.75 * stock_leg['net'] + .25 * sector_leg['net'])
            # Keep the original stress loss, but don't compound an entire missing market as a trade.
            gap = not np.isfinite(stocks.close[t + 1:t + _STEP + 1]).any(axis=1).all()
            if combined is not None:
                j = t - offset
                gap |= not np.isfinite(sectors.close[j + 1:j + _STEP + 1]).any(axis=1).all()
            periods.append(dict(
                market_data_gap=gap,
                last_sector_training_exit=str(dates[known[-1][0]]) if sector_leg is not None else None,
                sector_features_through=str(dates[t - sectors.release_lag]) if fund is not None else None,
                as_of=str(dates[t]), enter=str(dates[t + 1]), exit=str(dates[t + _STEP]),
                last_training_exit=str(last_exit), stocks=stock_leg, sectors=sector_leg,
                liquid_stocks=liquid, baseline=baseline, exposure_matched=matched,
                combined=combined, exposure=exposure, eligible=len(s.codes),
                validation=validation, sector_validation=sector_validation,
                downside_only=_basket(s, -risk, 15, friction),
                liquid_sectors=liquid_fund, combined_recovered=recovered,
                exposure_matched_recovered=recovered_reference,
                forecast=dict(market_up=up, downside_mean=float(risk.mean()),
                              stock_returns_mean=expected[:, :3].mean(axis=0).tolist()),
            ))

        # Deliberately add labels after prediction. No current outcomes can
        # influence the fitted models, ranking, or ex ante exposure.
        if s.training.sum() >= 15:
            y = s.outcomes[s.training]
            stock_history.append((s.features[s.training], y))
            market_history.append((market_x, np.array([float(y[:, 2].mean() > 0)])))
            last_exit = dates[t + _STEP]
        if fund is not None and fund.training.sum() >= 3:
            y = fund.outcomes[fund.training, 2:3]
            sector_history.append((t + _STEP, fund.features[fund.training], y - y.mean()))
    comparison = _compare(periods)
    result = dict(status='research_only' if comparison['matched_periods'] else 'insufficient_history',
                start=str(start), slippage_bps=slippage_bps, input_sha256=hashes,
                sector_basis='fsc_reference_change' if sectors.release_lag else 'legacy_panel',
                sector_publication_lag_sessions=sectors.release_lag,
                sector_end=str(dates[offset + len(sectors.close) - 1]),
                replay_end=str(dates[-1]), survivorship_controlled=False,
                periods=periods, comparison=comparison, excluded_stock_codes=excluded, execution_evidence='unverified')
    if latest_risk:
        result['latest_risk'] = _latest(stocks, dates, stock_history, last_exit)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--replay', type=Path, required=True)
    parser.add_argument('--start', type=date.fromisoformat, default=date(2018, 1, 1))
    parser.add_argument('--slippage-bps', type=float, default=15.)
    parser.add_argument('--latest-risk', action='store_true')
    args = parser.parse_args(argv)
    result = replay(args.replay, start=args.start, slippage_bps=args.slippage_bps,
                    latest_risk=args.latest_risk)
    print(json.dumps(result, sort_keys=True, allow_nan=False))


if __name__ == '__main__':
    os.nice(10)
    main()
