"""Cost-aware KRX WAIT limits for shadow pricing. Never grants order authority."""

from bisect import bisect_right
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

MIN_RATIO = Decimal('1.80')


def tick(price):
    """KRX ordinary shares in KRW. ETF tick rules differ."""
    return (1, 5, 10, 50, 100, 500, 1000)[bisect_right((2000, 5000, 20000, 50000, 200000, 500000), price)]


def _number(value):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError('invalid price input') from exc
    if not number.is_finite() or number < 0:
        raise ValueError('invalid price input')
    return number


def _down(price):
    return int(price // tick(price)) * tick(price)


@dataclass(frozen=True)
class QuoteDecision:
    limit: int
    ratio: Decimal
    eligible: bool


@dataclass(frozen=True)
class WaitPricing:
    trigger: Decimal
    ceiling: Decimal
    target: Decimal
    stop: Decimal
    risk_stop: Decimal
    cost: Decimal
    breakout: bool
    atr: Decimal

    def _limit(self, cost):
        # (target - price - costs) / (price - risk_stop + costs) >= MIN_RATIO.
        economic = (self.target + MIN_RATIO * self.risk_stop) / ((1 + MIN_RATIO) * (1 + cost))
        limit = _down(min(self.ceiling, economic))
        if limit <= self.stop or (self.breakout and limit < self.trigger):
            return 0
        return limit

    @property
    def cap(self):
        """Best possible limit before the spread is known. Used to reserve funds only."""
        return self._limit(self.cost)

    @property
    def unit_risk(self):
        floor = self.atr * (Decimal('0.5') if self.breakout else 1)
        return max(self.cap - self.risk_stop, floor) + self.cap * self.cost

    def quantity(self, *, cash, risk):
        """Reserve both cash and loss budget at the pre-open ceiling, rounding down."""
        funds, loss = _number(cash), _number(risk)
        if not self.cap:
            return 0
        paid = self.cap * (1 + self.cost)
        return int(min(funds // paid, loss // self.unit_risk))

    def quote(self, *, bid, ask, depth):
        """Caller supplies one fresh paired book. Never carry forward the first spread."""
        bid, ask = _number(bid), _number(ask)
        if not 0 < bid < ask or type(depth) is not int or depth <= 0:
            raise ValueError('invalid market depth')
        if bid % tick(bid) or ask % tick(ask):
            raise ValueError('off-grid quote')
        fraction = self.cost + 2 * (ask - bid) / (ask + bid)
        limit = self._limit(fraction)
        if bid <= self.stop or ask > self.ceiling or self.breakout and ask < self.trigger:
            return QuoteDecision(limit, Decimal(0), False)
        fee = ask * fraction
        ratio = (self.target - ask - fee) / (ask - self.risk_stop + fee)
        return QuoteDecision(limit, ratio, ask <= limit and ratio >= MIN_RATIO)


def pricing_plan(row, atr, *, cost_bps=50, chase_ticks=0):
    """Freeze structural bounds. ATR affects admissible risk, never the actual exit."""
    role = row['decision_agent_name']
    short = role == 'short-term-decider'
    if role not in ('short-term-decider', 'signal-decider') or row['buy_direction'] != (
        'at_or_above' if short else 'at_or_below'
    ):
        raise ValueError('unsupported WAIT direction')
    trigger, chase, target, stop = (
        _number(row[k]) for k in ('trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price')
    )
    volatility, cost = _number(atr), _number(cost_bps) / 10000
    if not 0 < stop < trigger <= chase < target or not 0 < volatility < trigger or not 0 < cost < 1:
        raise ValueError('invalid WAIT levels or cost')
    ceiling = trigger
    if short:
        if chase_ticks is None:
            ceiling = chase
        else:
            if type(chase_ticks) is not int or chase_ticks not in (0, 1, 2):
                raise ValueError('unsupported chase allowance')
            for _ in range(chase_ticks):
                ceiling = min(chase, ceiling + tick(ceiling))
    risk_stop = stop if short else min(stop, Decimal(_down(trigger - volatility)))
    return WaitPricing(trigger, ceiling, target, stop, risk_stop, cost, short, volatility)
