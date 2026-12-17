"""Paper-only KRX costs. The entry hurdle and the cost of a trade are independent."""

import json
from dataclasses import dataclass
from datetime import date, timedelta
from hashlib import sha256

import numpy as np

MIN_PREDICTED_GROSS_PCT = 0.51
# Realized, effective rates from the audited KIS sample, held fixed as a
# reference scenario. They do not reconstruct historical account charges.
BUY_COMMISSION_PCT = 0.003505814
SELL_COMMISSION_PCT = 0.003562170
SELL_TAX_PCT = 0.199783802
ASSUMED_BPS = 15.0
ADDITIONAL_STRESS_BPS = 50.0


@dataclass(frozen=True)
class PaperCosts:
    buy_slippage_bps: float = ASSUMED_BPS
    sell_slippage_bps: float = ASSUMED_BPS
    buy_source: str = 'assumed_stress'
    sell_source: str = 'assumed_stress'

    @classmethod
    def restore(cls, frozen: dict) -> 'PaperCosts':
        costs = cls(
            frozen['buy_slippage_bps'], frozen['sell_slippage_bps'], frozen['buy_source'], frozen['sell_source']
        )
        for bps, source in ((costs.buy_slippage_bps, costs.buy_source), (costs.sell_slippage_bps, costs.sell_source)):
            if (
                type(bps) not in (float, int)
                or not ASSUMED_BPS <= bps < 10_000 - ADDITIONAL_STRESS_BPS
                or source not in ('assumed_stress', 'regular_upper_stress')
                or (source == 'assumed_stress' and bps != ASSUMED_BPS)
            ):
                raise ValueError('Invalid frozen paper slippage')
        if any(frozen.get(key) != value for key, value in costs.describe().items()):
            raise ValueError('Inconsistent frozen paper costs')
        return costs

    def multiplier(self, extra_bps: float = 0.0) -> float:
        """Net sale proceeds per gross price divided by total entry cost per gross price."""
        paid = (1 + (self.buy_slippage_bps + extra_bps) / 10_000) * (1 + BUY_COMMISSION_PCT / 100)
        received = (1 - (self.sell_slippage_bps + extra_bps) / 10_000) * (
            1 - (SELL_COMMISSION_PCT + SELL_TAX_PCT) / 100
        )
        return received / paid

    def describe(self) -> dict:
        return {
            'buy_commission_pct': BUY_COMMISSION_PCT,
            'sell_commission_pct': SELL_COMMISSION_PCT,
            'sell_tax_pct': SELL_TAX_PCT,
            'buy_slippage_bps': self.buy_slippage_bps,
            'sell_slippage_bps': self.sell_slippage_bps,
            'buy_source': self.buy_source,
            'sell_source': self.sell_source,
            'gross_to_net_multiplier': self.multiplier(),
            'round_trip_cost_pct': 100 * (1 - self.multiplier()),
            'stress_multiplier': self.multiplier(ADDITIONAL_STRESS_BPS),
            'additional_stress_bps_per_side': ADDITIONAL_STRESS_BPS,
        }

    def performance(self, buys: np.ndarray, baseline: np.ndarray) -> dict:
        # Spread identical capital across the composite quintile. Empty
        # forecast slots stay in cash on both sides of the comparison.
        slots = len(baseline)
        net = ((100 + buys) * self.multiplier() - 100).sum() / slots
        benchmark = ((100 + baseline.mean()) * self.multiplier() - 100) * len(buys) / slots
        stress = ((100 + buys) * self.multiplier(ADDITIONAL_STRESS_BPS) - 100).sum() / slots
        return {
            'net_pct': float(net),
            'excess_pp': float(net - benchmark),
            'stress_pct': float(stress),
            'benchmark_pct': float(benchmark),
            'positions': len(buys),
        }


REFERENCE = PaperCosts()


def _upper(row: dict) -> float | None:
    counts = ('orders', 'filled', 'matched', 'days')
    if not set(counts).issubset(row):
        raise ValueError('Missing Exec slippage counts')
    orders, filled, matched, days = (row[key] for key in counts)
    if (
        row.get('session') != 'regular'
        or any(type(v) is not int for v in (orders, filled, matched, days))
        or not 0 <= days <= matched <= filled <= orders
        or days > 60
        or type(row.get('usable')) is not bool
    ):
        raise ValueError('Invalid Exec slippage cohort')
    if not row['usable']:
        return None
    if 'upper_mid_bps' not in row or 'adverse_mid_bps' not in row:
        raise ValueError('Missing Exec slippage estimate')
    upper, mean = row['upper_mid_bps'], row['adverse_mid_bps']
    if (
        matched < 30
        or days < 10
        or matched * 5 < filled * 4
        or any(type(v) not in (int, float) for v in (upper, mean))
        or not 0 <= mean <= upper < 10_000 - ADDITIONAL_STRESS_BPS
        or upper - mean > max(5, mean * 0.5)
    ):
        raise ValueError('Unsupported Exec slippage estimate')
    return float(upper)


def forecast_costs(week: date, slippage: dict | None) -> PaperCosts:
    """Only raise prospective stress. Regular-session fills cannot establish auction costs."""
    if slippage is None:
        return REFERENCE
    body = dict(slippage)
    integrity = body.pop('integrity', None)
    raw = json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    digest = sha256(raw.encode()).hexdigest()
    if (
        integrity
        != {'algorithm': 'sha256', 'canonicalization': 'json-sort-keys-compact-utf8-v1', 'payload_sha256': digest}
        or body.get('schema_version') != 'weekly-slippage-v1'
        or body.get('advisory_only') is not True
        or week.weekday()
        or body.get('week_start') != str(week)
        or body.get('window_start') != str(week - timedelta(weeks=11))
        or body.get('through') != str(week + timedelta(days=4))
    ):
        raise ValueError('Expected verified same-week Exec slippage')
    rows = body.get('estimates')
    sides = ('buy', 'sell')
    kinds = ('limit', 'market')
    coverage = body.get('coverage')
    if (
        not isinstance(rows, list)
        or len(rows) != 4
        or not isinstance(coverage, dict)
        or not all(isinstance(r, dict) for r in rows)
        or {(r.get('side'), r.get('order_type')) for r in rows} != {(s, k) for s in sides for k in kinds}
    ):
        raise ValueError('Invalid Exec slippage categories')
    upper = {(r['side'], r['order_type']): _upper(r) for r in rows}
    for field in ('orders', 'filled', 'matched'):
        if type(coverage.get(field)) is not int or sum(r[field] for r in rows) > coverage[field]:
            raise ValueError('Inconsistent Exec slippage coverage')

    # There is no known future order type. A sparse type prevents importing
    # a more favorable estimate from another cohort for this side.
    def scenario(side: str) -> tuple[float, str]:
        limit, market = (upper[side, kind] for kind in kinds)
        if limit is not None and market is not None and max(limit, market) > ASSUMED_BPS:
            return max(limit, market), 'regular_upper_stress'
        return ASSUMED_BPS, 'assumed_stress'

    buy, buy_source = scenario('buy')
    sell, sell_source = scenario('sell')
    return PaperCosts(buy, sell, buy_source, sell_source)
