"""Offline sensitivities for frozen KRX decisions. No forecasts or trade signals."""

import math
from datetime import date, datetime
from typing import TypeGuard

from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR


def _missing(reason):
    return {
        'status': 'unavailable',
        'reason': reason,
        'gaps': [reason],
        'metrics': {},
        'evidence': {},
    }


def _number(value) -> TypeGuard[float]:
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def _captured(value, cutoff):
    try:
        stamp = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return None
    return stamp if stamp.utcoffset() is not None and cutoff.utcoffset() is not None and stamp < cutoff else None


def _confirmed(row, cutoff):
    if (
        isinstance(row, dict)
        and row.get('confirmed') is True
        and isinstance(row.get('source'), str)
        and row['source'].strip()
    ):
        return _captured(row.get('captured_at'), cutoff)
    return None


def valuation_review(
    factors: dict,
    *,
    day: date,
    cutoff: datetime,
    rates_pct=((2, 4), (3, 5), (4, 6)),
    forward: dict | None = None,
) -> dict:
    """Illustrative annual nominal KRW (risk-free, equity premium) pairs in percentage points."""
    if not isinstance(factors, dict) or not CALENDAR.is_session(day.isoformat()):
        return _missing('missing_factor')
    value, beta = factors.get('value'), factors.get('beta')
    if not isinstance(value, dict) or not isinstance(beta, dict):
        return _missing('missing_factor')
    close = CALENDAR.session_close(day.isoformat())
    for row, source in ((value, 'value_factor_v1'), (beta, 'beta_v1')):
        if row.get('source') != source:
            return _missing('missing_factor')
        captured = _captured(row.get('captured_at'), cutoff)
        provenance = row.get('freshness_provenance')
        if (
            row.get('market_date') != day.isoformat()
            or not captured
            or captured < close
            or not isinstance(provenance, dict)
            or provenance.get('freshness_status') != 'fresh'
        ):
            return _missing('invalid_factor_window')
    b, y = beta.get('beta_120d'), value.get('dividend_yield')
    if (
        not _number(b)
        or beta.get('low_beta_classification') == 'insufficient_history'
        or not isinstance(beta.get('benchmark_id'), str)
        or not beta['benchmark_id'].strip()
    ):
        return _missing('missing_beta')
    evidence = {
        'market_date': day.isoformat(),
        'beta_captured_at': beta['captured_at'],
        'yield_captured_at': value['captured_at'],
        'yield_source': value['source'],
        'rates_basis': 'illustrative_annual_nominal_krw',
    }
    if forward is not None:
        known = _confirmed(forward, cutoff)
        if (
            not known
            or known < close
            or forward.get('market_date') != day.isoformat()
            or forward.get('stable_dividends') is not True
        ):
            return _missing('invalid_forward_yield')
        y = forward.get('dividend_yield_pct')
        evidence.update(yield_captured_at=known.isoformat(), yield_source=forward['source'])
    if not _number(y) or y <= 0:
        return _missing('missing_positive_dividend_yield')
    scenarios = []
    for risk_free, premium in rates_pct:
        if not _number(risk_free) or not _number(premium):
            raise ValueError('Expected finite nominal KRW rates in percent')
        cost = risk_free + b * premium
        growth = cost - y if forward is not None else (cost - y) / (1 + y / 100)
        if not math.isfinite(cost) or not -100 < growth < cost:
            return _missing('invalid_gordon_domain')
        scenarios.append(
            {
                'risk_free_pct': risk_free,
                'erp_pct': premium,
                'cost_of_equity_pct': cost,
                'implied_growth_pct': growth,
            }
        )
    if not scenarios:
        raise ValueError('At least one rate scenario is required')
    metrics = {
        'basis': 'fixed_d1' if forward is not None else 'trailing_d0_proxy',
        'dividend_yield_pct': y,
        'benchmark_id': beta['benchmark_id'],
        'beta_120d': b,
        'scenarios': scenarios,
    }
    gaps = [] if forward is not None else ['dividend_stability_unverified', 'no_confirmed_forward_yield']
    return {
        'status': 'available',
        'metrics': metrics,
        'evidence': evidence,
        'gaps': gaps,
    }


def _net_usd(flows, cutoff):
    if not _confirmed(flows, cutoff):
        return None
    try:
        maturity = date.fromisoformat(flows.get('flow_maturity'))
    except (ValueError, TypeError):
        return None
    if flows.get('hedge_maturity') != maturity.isoformat() or maturity < cutoff.astimezone(KST).date():
        return None
    amounts = [flows.get(k) for k in ('receipts_usd', 'payments_usd', 'sold_forward_usd')]
    if not all(_number(v) and v >= 0 for v in amounts):
        return None
    return amounts[0] - amounts[1] - amounts[2]


def fx_review(series: list | None, *, day: date, cutoff: datetime, flows: dict | None = None) -> dict:
    """Shock a dated FRED quote. A higher KRW per USD means weaker KRW."""
    if not isinstance(series, list):
        return _missing('missing_or_ambiguous_fx')
    quotes = [r for r in series if isinstance(r, dict) and r.get('series_id') == 'DEXKOUS']
    if len(quotes) != 1:
        return _missing('missing_or_ambiguous_fx')
    quote = quotes[0]
    rate, fresh = quote.get('latest_value'), quote.get('freshness')
    if (
        quote.get('source') != 'fred'
        or quote.get('status') != 'available'
        or quote.get('source_status') != 'available'
        or quote.get('unit') != 'KRW per USD'
        or not _number(rate)
        or rate <= 0
        or not isinstance(fresh, dict)
    ):
        return _missing('invalid_fx_quote')
    fetched = _captured(fresh.get('fetched_at'), cutoff)
    ttl = fresh.get('stale_after_hours')
    try:
        observed = date.fromisoformat(quote.get('observation_date', ''))
    except (TypeError, ValueError):
        return _missing('invalid_fx_observation')
    if (
        not fetched
        or observed > min(day, fetched.astimezone(KST).date())
        or fresh.get('freshness_status') != 'fresh'
        or not _number(ttl)
        or (cutoff - fetched).total_seconds() > ttl * 3600
    ):
        return _missing('invalid_fx_window')
    evidence = {'source': 'fred', 'series_id': 'DEXKOUS', 'unit': quote['unit']}
    net = _net_usd(flows, cutoff)
    gaps = []
    if net is None or flows is None:
        gaps.append('missing_usd_flows' if flows is None else 'invalid_usd_flows')
    else:
        evidence.update(
            flows=flows['source'],
            captured_at=flows['captured_at'],
            maturity=flows['flow_maturity'],
        )
    scenarios = []
    for shock in (-10, 10):
        change = rate * (shock / 100)
        shocked = rate + change
        impact = None if net is None else net * change
        if (
            not math.isfinite(shocked)
            or not math.isfinite(1 / shocked)
            or (impact is not None and not _number(impact))
        ):
            return _missing('invalid_fx_scenario')
        scenarios.append(
            {
                'shock_pct': shock,
                'krw_per_usd': shocked,
                'usd_per_krw': 1 / shocked,
                'change_krw_per_usd': change,
                'flow_impact_krw': impact,
            }
        )
    metrics = {
        'krw_per_usd': rate,
        'observation_date': observed.isoformat(),
        'fetched_at': fetched.isoformat(),
        'net_usd': net,
        'scenarios': scenarios,
    }
    return {
        'status': 'available',
        'metrics': metrics,
        'evidence': evidence,
        'gaps': gaps,
    }
