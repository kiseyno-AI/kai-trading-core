"""Virtual KRX session stress scenarios, without sleeping or using a broker."""
from __future__ import annotations

import argparse
from collections import Counter, deque
import heapq
import json
import math
import random

SESSION_MS = 6 * 3600_000 + 30 * 60_000


def latency_ms(rng: random.Random, mode: str) -> int:
    if mode == 'fast':
        return 0
    if mode == 'observed':
        # Approximate Core audit durations less shared admission. Not exchange RTT.
        points = [(0, 120), (5, 624), (50, 1140), (90, 5025), (95, 7312), (99, 12828), (100, 15000)]
        p = rng.random() * 100
        for (a, low), (b, high) in zip(points, points[1:]):
            if p < b:
                return round(low + (high - low) * (p - a) / (b - a))
    return rng.randint(25, 180)


def peak(starts: list[int]) -> int:
    window: deque[int] = deque()
    maximum = 0
    for t in sorted(starts):
        while window and t - window[0] >= 1000:
            window.popleft()
        window.append(t)
        maximum = max(maximum, len(window))
    return maximum


def simulate(*, daily_limit: int | None = None, extra_rps: int = 0, mode: str = 'observed',
             seed: int = 42, demo: bool = False, symbols: int = 100, confirm: bool = False) -> dict:
    """Independent serial producers. Requeue ledger waits without reserving the shared lane."""
    if not 1 <= symbols <= 100 or not 0 <= extra_rps <= 30 or (daily_limit is not None and daily_limit < 1):
        raise ValueError('Use 1..100 symbols, 0..30 extra requests/s and a positive optional limit')
    rng = random.Random(seed)
    queue: list[tuple[int, str, int, int]] = []
    # Workload assumptions, not a claim that these calls always occur in production.
    # (reads per cycle, minimum cycle ms, post-cycle sleep ms)
    workloads = {
        'core_watch': (math.ceil(symbols / 30) + int(confirm), 0, 2000 if demo else 1000),
        'core_kospi': (3, 15000, 0), 'core_kosdaq': (3, 15000, 0),
        'core_ledger': (2, 60000, 0), 'exec_ledger': (2, 10000, 0),
        'exec_watch': (1, 1000, 0), 'exec_sector': (1, 5000, 0),
        'auth': (2, SESSION_MS, 0),
    }
    for name in workloads:
        heapq.heappush(queue, (0, name, 0, 0))
    # External demand is independent of round-trip time.
    for i in range(extra_rps):
        workloads[f'extra_{i}'] = (1, 1000, 0)
        heapq.heappush(queue, (0, f'extra_{i}', 0, 0))
    starts: list[int] = []
    ledger_starts: list[int] = []
    arrivals: list[int] = []
    by_workload: Counter[str] = Counter()
    hourly: Counter[str] = Counter()
    next_slot = next_ledger = timeouts = after_close = max_wait = 0
    while queue:
        at, name, index, cycle = heapq.heappop(queue)
        extra = name.startswith('extra_')
        if at >= SESSION_MS:
            continue
        is_ledger = name.endswith('_ledger')
        if is_ledger and at < next_ledger:
            # The ledger-specific wait precedes admission to the shared lane.
            heapq.heappush(queue, (next_ledger, name, index, cycle))
            continue
        arrivals.append(at)
        start = max(at, next_slot)
        if start - at >= 10000:
            timeouts += 1
            done = at + 10000
        elif start >= SESSION_MS:
            after_close += 1
            continue
        else:
            max_wait = max(max_wait, start - at)
            starts.append(start)
            if is_ledger:
                ledger_starts.append(start)
                next_ledger = start + 1110
            next_slot = start + (1010 if demo else 110)
            by_workload['extra' if extra else name] += 1
            hourly[f'{9 + start // 3600000:02d}'] += 1
            done = start + latency_ms(rng, mode)
        size, cadence, sleep = workloads[name]
        if index + 1 == size:
            following = cycle + cadence if extra else max(cycle + cadence, done + sleep)
            heapq.heappush(queue, (following, name, 0, following))
        else:
            pause = 1100 if demo and name == 'core_watch' else 0
            heapq.heappush(queue, (done + pause, name, index + 1, cycle))
    return dict(mode=mode, demo=demo, symbols=symbols, extra_rps=extra_rps, confirm=confirm, seed=seed,
                total=len(starts), hourly_rest=dict(hourly), by_workload=dict(by_workload),
                attempts=len(arrivals), unpaced_peak=peak(arrivals), paced_peak=peak(starts),
                ledger_peak=peak(ledger_starts), max_admitted_wait_ms=max_wait,
                admission_timeouts=timeouts, after_close=after_close, daily_limit=daily_limit,
                daily_limit_exceeded=None if daily_limit is None else len(starts) > daily_limit)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--daily-limit', type=int)
    parser.add_argument('--mode', choices=['fast', 'observed', 'normal'], default='observed')
    parser.add_argument('--symbols', type=int, default=100)
    parser.add_argument('--extra-rps', type=int, default=0)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--confirm', action='store_true')
    parser.add_argument('--demo', action='store_true')
    print(json.dumps(simulate(**vars(parser.parse_args())), indent=2))
