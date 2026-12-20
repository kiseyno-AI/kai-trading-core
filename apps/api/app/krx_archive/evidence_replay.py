"""Compare numeric signals on identical KRX stock baskets, outside the trading pipeline."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import numpy as np

from . import replay_models as models
from .earnings import earnings_as_of
from .history import read_archive
from .times import final_flow_available


def flow_as_of(path: Path, signal: date, entry: date, *, boards=None) -> dict[str, np.ndarray]:
    """Require all three observations for exactly this session, known at midnight before entry."""
    if signal >= entry:
        raise ValueError('expected a later entry session')
    investors: dict[str, list[tuple]] = defaultdict(list)
    shorts: dict[str, list[tuple]] = defaultdict(list)
    with read_archive(path) as db:
        for table, fields, target in (
            ('investors', 'investor, net_volume', investors),
            ('shorts', 'short_volume, total_volume', shorts),
        ):
            for code, market, stamp, a, b in db.execute(f"""
                    SELECT symbol, market, captured_at, {fields} FROM flow_{table}
                    WHERE market_date=? AND source='pykrx' AND symbol=scope_key
                      AND market IN ('KOSPI','KOSDAQ') AND available_date<=?
            """, (signal.isoformat(), entry.isoformat())):
                if final_flow_available(stamp, signal, entry, shorts=table == 'shorts'):
                    target[code].append((market, a, b))
    result = {}
    for code, records in shorts.items():
        if len(records) != 1:
            continue
        market, short, volume = records[0]
        if boards is not None and boards.get(code) != market:
            continue
        flows = [(group, net) for board, group, net in investors[code]
                 if board == market and group in ('외국인', '기관합계')]
        if len(flows) != 2 or len(dict(flows)) != 2:
            continue
        by_group = dict(flows)
        values = (by_group['외국인'], by_group['기관합계'], short, volume)
        if (all(isinstance(v, int) for v in values) and volume > 0 and 0 <= short <= volume
                and all(abs(v) <= volume for v in values[:2])):
            result[code] = np.array(values[:3], dtype=float) / volume
    return result


def income_as_of(root: Path, entry: date) -> dict[str, float]:
    """Bound signed changes without dividing by a tiny prior-year profit or discarding losses."""
    latest: dict[str, tuple[str, float | None]] = {}
    for row in earnings_as_of(root, entry):
        if row['fs_div'] != 'CFS' or row['metric_key'] != 'operating_income':
            continue
        code, period = row['symbol'], row['period_end']
        if not 0 < (entry - date.fromisoformat(period)).days <= 200:
            continue
        if code in latest and period < latest[code][0]:
            continue
        value = None
        if (row['prior'] is not None and row['currency'] == 'KRW'
                and (code not in latest or period > latest[code][0])):
            denominator = abs(row['actual']) + abs(row['prior'])
            if denominator:
                value = row['yoy_change'] / denominator
        latest[code] = (period, value)
    return {code: x for code, (_, x) in latest.items() if x is not None}


def raw_panel(path: Path, dates: list[date], boards: dict[str, str]) -> models.Panel:
    """Separate raw observations, with no fallback to the older adjusted price panel."""
    calendar = {day.isoformat(): i for i, day in enumerate(dates)}
    columns = {(board, code): i for i, (code, board) in enumerate(boards.items())}
    opened, close, turnover = np.full((3, len(dates), len(boards)), np.nan)
    present = defaultdict(set)
    with read_archive(path) as db:
        for day, market, symbol, op, mark, volume in db.execute("""
                SELECT day,market,symbol,open,close,volume FROM prices
                WHERE day BETWEEN ? AND ? AND series='stock' AND usable=1
                  AND open>0 AND close>0 AND volume>0
        """, (str(dates[0]), str(dates[-1]))):
            if day not in calendar:
                raise ValueError('unexpected stock session')
            i = calendar[day]
            present[i].add(market)
            j = columns.get((market, symbol))
            if j is not None:
                opened[i, j], close[i, j], turnover[i, j] = op, mark, mark * volume
    for i, markets in present.items():
        if markets != {'KOSPI', 'KOSDAQ'}:
            opened[i] = close[i] = turnover[i] = np.nan
    return models.Panel(np.array(list(boards)), opened, close, turnover)


def _targets(panel, t, positions, horizon):
    # The same cash slots are held from next open through the horizon close.
    entry = panel.opened[t + 1, positions].astype(float)
    anchor = panel.close[t, positions].astype(float)
    entered = (entry >= .695 * anchor) & (entry < 1.295 * anchor)
    path = panel.close[t:t + horizon + 1, positions].astype(float)
    valid = (entered & np.isfinite(path).all(axis=0)
             & (np.abs(path[1:] / path[:-1] - 1) <= .305).all(axis=0)
             & (path[-1] > .705 * path[-2]))
    return entered, np.where(valid, path[-1] / np.where(entered, entry, 1) - 1, np.nan)


def _archive_state(path: Path):
    sidecars = (Path(str(path) + suffix) for suffix in ('-shm', '-wal', '-journal'))
    if (path.is_symlink() or not path.is_file()
            or any(item.exists() or item.is_symlink() for item in sidecars)):
        raise ValueError('expected closed research archives')
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def _cost_baskets(codes, entered, y, scores, friction):
    """Predictions are simple gross returns. Friction multiplies the final wealth ratio."""
    if not {'price_flow_income', 'liquidity'} <= scores.keys():
        raise ValueError('the cost control requires combined and liquidity rankings')
    result = {}
    for name, score in scores.items():
        if name == 'liquidity':
            continue
        keep = np.isfinite(score) & (score > 1 / friction - 1)
        result[name] = models.paper_basket(codes[keep], entered[keep], y[keep], score[keep], 15, friction)
    # Match the combined forecast's proposed slots before checking the open.
    size = len(result['price_flow_income']['symbols'])
    liquid = np.argsort(-scores['liquidity'], kind='stable')[:size]
    result['liquidity'] = models.paper_basket(
        codes[liquid], entered[liquid], y[liquid], scores['liquidity'][liquid], 15, friction,
    )
    return result


def _cost_summary(periods):
    summary = {}
    if periods:
        for name in periods[0]['cost_baskets']:
            lots = [p['cost_baskets'][name] for p in periods]
            summary[name] = dict(
                proposed=sum(len(b['symbols']) for b in lots),
                entries=sum(b['entry_count'] for b in lots),
                unresolved=sum(b['unresolved'] for b in lots),
                active_periods=sum(b['entry_count'] > 0 for b in lots),
                net=models._summarize([b['net'] for b in lots]),
                recovered=models._summarize([b['net_if_recovered'] for b in lots]),
            )
    return summary


def evaluate(replay: Path, flow: Path, earnings: Path, *, start: date, slippage_bps=15.,
             raw: Path | None = None, horizon: int = 5, compare_costs: bool = False) -> dict:
    """Expanding walk-forward comparison. Freeze the same complete cases for all variants."""
    if horizon not in (1, 5):
        raise ValueError('expected one or five sessions')
    warmup = 24 if horizon == 1 else 8
    friction = models.round_trip_multiplier(slippage_bps)
    dates, panel, _, _, hashes, _ = models._load(replay)
    flows = flow / 'flow.sqlite3'
    sources = [flows, earnings / 'filings.sqlite3']
    if raw is not None:
        sources.append(raw / 'historical_prices.sqlite3')
    before = [_archive_state(path) for path in sources]
    for path in sources:
        with path.open('rb') as stream:
            hashes[path.name] = hashlib.file_digest(stream, 'sha256').hexdigest()
    if start not in dates or dates.index(start) < 60:
        raise ValueError('start requires a valid signal session and 60 prior sessions')
    with (replay / 'universe.csv').open(encoding='utf-8-sig', newline='') as stream:
        boards = {r['symbol']: r['market'] for r in csv.DictReader(stream) if r['stock'] == 'True'}
    if any(boards[c] not in ('KOSPI', 'KOSDAQ') for c in panel.codes):
        raise ValueError('comparison requires market-qualified stocks')
    skipped: Counter[str] = Counter()
    first = dates.index(start)
    if raw is not None:
        dates = dates[first - 60:]
        first = 60
        panel = raw_panel(sources[-1], dates, {c: boards[c] for c in panel.codes})
        observed_dates = np.flatnonzero(np.isfinite(panel.close).any(axis=1))
        if not len(observed_dates):
            skipped['no_raw_observations'] += 1
        dates = dates[:observed_dates[-1] + 1] if len(observed_dates) else []
    history: list[tuple[np.ndarray, np.ndarray]] = []
    periods: list[dict] = []
    last_exit = None
    for t in range(first, len(dates) - horizon, horizon):
        signal = models._features(panel, t)
        if signal is None:
            skipped['price_history'] += 1
            continue
        observed = flow_as_of(flows, dates[t], dates[t + 1], boards=boards)
        usable, _, prices = signal
        codes = panel.codes[usable]
        potential = [i for i, code in enumerate(codes) if code in observed]
        if len(potential) < 15:
            skipped['flow'] += 1
            continue
        income = income_as_of(earnings, dates[t + 1])
        keep = [i for i in potential if codes[i] in income]
        if len(keep) < 15:
            skipped['income'] += 1
            continue
        codes = codes[keep]
        x = np.column_stack((prices[keep], [observed[c] for c in codes], [income[c] for c in codes]))
        entered, y = _targets(panel, t, np.flatnonzero(usable)[keep], horizon)
        known = np.isfinite(y)
        if len(history) >= warmup:
            scores = {'liquidity': prices[keep, -1]}
            for name, width in (('price', 6), ('price_flow', 9), ('price_flow_income', 10)):
                train = [(features[:, :width], labels[:, None]) for features, labels in history]
                scores[name] = models._predict(train, x[:, :width])[:, 0]
            baskets = {name: models.paper_basket(codes, entered, y, score, 15, friction)
                       for name, score in scores.items()}
            period = dict(signal=str(dates[t]), entry=str(dates[t + 1]), exit=str(dates[t + horizon]),
                          last_training_exit=last_exit, training_periods=len(history),
                          eligible=len(codes), price_eligible=len(prices), resolved=int(known.sum()),
                          baskets=baskets)
            if compare_costs:
                period['cost_baskets'] = _cost_baskets(codes, entered, y, scores, friction)
            periods.append(period)
        if known.sum() >= 15:
            history.append((x[known], y[known]))
            last_exit = str(dates[t + horizon])
        else:
            skipped['training_labels'] += 1
    if before != [_archive_state(path) for path in sources]:
        raise ValueError('archive changed during replay')
    comparison = {}
    if periods:
        for name in periods[0]['baskets']:
            lots = [p['baskets'][name] for p in periods]
            excess = np.array([p['baskets'][name]['net'] - p['baskets']['price']['net'] for p in periods])
            comparison[name] = dict(mean_vs_price=float(excess.mean()), ci95_vs_price=models._block_interval(excess),
                                    **models._summarize([b['net'] for b in lots]),
                                    unresolved=sum(b['unresolved'] for b in lots),
                                    recovered=models._summarize([b['net_if_recovered'] for b in lots]))
    result = dict(status='research_only' if periods else 'insufficient_history',
                  horizon=horizon, price_source='raw_archive' if raw else 'replay', start=str(start),
                  slippage_bps=slippage_bps, input_sha256=hashes,
                  training_periods=len(history), skipped=dict(skipped), periods=periods, comparison=comparison)
    if compare_costs:
        result.update(break_even_return=1 / friction - 1, cost_comparison=_cost_summary(periods))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('replay', 'flow', 'earnings'):
        parser.add_argument('--' + name, required=True, type=Path)
    parser.add_argument('--horizon', type=int, choices=(1, 5), default=5)
    parser.add_argument('--raw', type=Path, help='standalone historical_prices.sqlite3 directory')
    parser.add_argument('--start', required=True, type=date.fromisoformat)
    parser.add_argument('--slippage-bps', type=float, default=15.)
    parser.add_argument('--compare-costs', action='store_true',
                        help='Also compare forecasts above round-trip break-even with cash in unused slots.')
    print(json.dumps(evaluate(**vars(parser.parse_args())), allow_nan=False))


if __name__ == '__main__':
    os.nice(15)
    main()
