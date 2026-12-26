"""Optional evidence for an existing KRX thesis. No decision or scoring logic."""

import logging
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import select

from app.agent_context.roles import (
    DECISION_SUPPORT_AGENT_NAMES,
    SHORT_TERM_DECIDER_AGENT_NAME,
)
from app.analytics.cash_flow_review import cash_flow_review, load_statements
from app.analytics.financing_review import financing_review, load_financing
from app.analytics.valuation_fx_review import fx_review, valuation_review
from app.db import session_scope
from app.db_models import SymbolIndustryProfile as Industry
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR

logger = logging.getLogger(__name__)


def financial_context_guidance(role: str, items: Sequence[dict[str, Any]]) -> str:
    if role not in DECISION_SUPPORT_AGENT_NAMES or not any(
        isinstance(item.get('signal_decider_policy'), dict)
        and item['signal_decider_policy'].get('financial_context')
        for item in items
    ):
        return ''
    tactical = role == SHORT_TERM_DECIDER_AGENT_NAME
    relevance = (
        'Require a 1-3 session catalyst or risk. '
        if tactical
        else 'Test cash durability, dividends and financing over your horizon. '
    )
    risks = 'tactical_risks' if tactical else 'decision_risks'
    return (
        'Test your existing thesis with signal_decider_policy.financial_context only if material. '
        f'{relevance}Cite the link, period and limits in supporting_evidence or {risks}. '
        'Never use it alone or in combination to set an action, gate, score, size or wait reason. '
        'Missing evidence is neutral. Count overlaps once. No scenario forecasts or issuer FX calls without net exposure.\n'
    )


def _dict(value):
    return value if isinstance(value, dict) else {}


def _market_evidence(item, day, cutoff):
    result = {}
    valuation = valuation_review(item.get('persisted_factor_rows'), day=day, cutoff=cutoff)['metrics']
    if valuation and valuation['benchmark_id'] in ('KOSPI_EQW', 'KOSDAQ_EQW'):
        result['valuation'] = {
            'basis': valuation['basis'],
            'benchmark': valuation['benchmark_id'],
            'beta_120d': round(valuation['beta_120d'], 4),
            'dividend_yield_pct': round(valuation['dividend_yield_pct'], 4),
            'dividend_stability': 'unverified',
            'illustrative_annual_krw': [
                {k: round(s[k], 3) for k in ('risk_free_pct', 'erp_pct', 'implied_growth_pct')}
                for s in valuation['scenarios']
            ],
        }
    fx = fx_review(_dict(item.get('macro_context')).get('series'), day=day, cutoff=cutoff)['metrics']
    if fx:
        result['fx'] = {
            'series': 'FRED DEXKOUS',
            'observation_date': fx['observation_date'],
            'krw_per_usd': fx['krw_per_usd'],
            'net_usd': fx['net_usd'],
            'scenario_krw_per_usd': {
                f'{s["shock_pct"]:+d}%': round(s['krw_per_usd'], 2) for s in fx['scenarios']
            },
        }
    return result


def _same_statement(snapshot, header, cutoff):
    filing = _dict(snapshot.get('filing'))
    period = _dict(snapshot.get('period'))
    statement = _dict(snapshot.get('statement'))
    try:
        captured = datetime.fromisoformat(filing.get('captured_at'))
    except (TypeError, ValueError):
        return False
    stored = header.captured_at
    return (
        captured.utcoffset() is not None
        and captured < cutoff
        and captured == (stored if stored.tzinfo else stored.replace(tzinfo=UTC))
        and filing.get('rcept_no') == header.rcept_no
        and filing.get('receipt_date') == header.receipt_date.isoformat()
        and statement.get('source_status') == '000'
        and statement.get('fs_div') == header.fs_div
        and statement.get('currency') == header.currency == 'KRW'
        and period.get('business_year') == header.business_year
        and period.get('report_code') == header.report_code
        and period.get('period_end_month') == header.period_end_month
    )


def _statement_evidence(snapshots, day, cutoff):
    """Resolve the exact stored filing for the batch. Never splice a different period into the thesis."""
    with session_scope(statement_timeout_ms=3000, lock_timeout_ms=500) as db:
        history = db.execute(
            select(Industry.symbol, Industry.business_line)
            .where(
                Industry.symbol.in_(snapshots),
                Industry.effective_from <= day,
                Industry.created_at < CALENDAR.session_close(str(day)),
            )
            .order_by(Industry.effective_from)
        )
        industries = dict(history.all())
        statements = load_statements(db, {(symbol, day, cutoff) for symbol in snapshots})
        matched = {}
        for (symbol, _, _), filing in statements.items():
            h = filing['header']
            if not _same_statement(snapshots[symbol], h, cutoff):
                continue
            pair = cash_flow_review(filing, day=day, cutoff=cutoff, industry=industries.get(symbol))
            if pair['status'] == 'matched':
                matched[symbol, h.rcept_no, h.fs_div] = pair
        financing = load_financing(db, set(matched))

    result = {}
    for key, pair in matched.items():
        symbol, _, scope = key
        source, metrics = pair['evidence'], pair['metrics']
        block = result[symbol] = {
            'filing': {
                'period_end': source['period'],
                'scope': scope,
                'income_basis': source['income_basis'],
            },
            'cash_flow': {
                'net_income_krw': metrics['net_income'],
                'operating_cash_flow_krw': metrics['operating_cash_flow'],
                **{
                    k: round(metrics[k], 4)
                    for k in ('conversion', 'accruals_to_average_assets')
                    if k in metrics
                },
            },
        }
        review = financing_review(financing.get(key), cutoff=cutoff, industry=industries.get(symbol))
        if review['status'] in ('available', 'partial'):
            basis, values = review['evidence'], review['metrics']
            stress = block['financing'] = {
                'profit_basis': basis['profit_basis'],
                'interest_basis': basis['interest_basis'],
                'coverage': round(values['coverage'], 3),
                'absolute_profit_drop_pct': basis['profit_shock_pct'],
                'earnings_stress_coverage': round(values['earnings_stress_coverage'], 3),
            }
            if review['status'] == 'available':
                stress.update(
                    current_borrowings_annual_shock_bps=basis['annual_shock_bps'],
                    stressed_coverage=round(values['stressed_coverage'], 3),
                )
    return result


def build_financial_contexts(
    items: Sequence[dict[str, Any]],
    *,
    market_date: date,
    knowledge_cutoff_at: str | None,
) -> dict[str, dict]:
    """Only ordinary shares, with dated inputs available before the decision cutoff."""
    try:
        cutoff = datetime.fromisoformat(knowledge_cutoff_at or '')
        if cutoff.utcoffset() is None or cutoff < CALENDAR.session_close(str(market_date)):
            return {}
    except (TypeError, ValueError, OverflowError):
        return {}
    evidence, snapshots = {}, {}
    for item in items:
        symbol = item.get('symbol')
        company = _dict(item.get('company'))
        if (
            not isinstance(symbol, str)
            or not symbol
            or item.get('market_date') != str(market_date)
            or company.get('symbol') != symbol
            or company.get('instrument_type') != 'equity'
            or company.get('is_preferred_share') is not False
        ):
            continue
        try:
            evidence[symbol] = _market_evidence(item, market_date, cutoff)
        except (ValueError, TypeError, ArithmeticError):
            evidence[symbol] = {}
        snapshot = _dict(_dict(item.get('fundamentals')).get('latest_snapshot'))
        if _dict(snapshot.get('filing')).get('receipt_date'):
            snapshots[symbol] = snapshot
    if snapshots:
        try:
            for symbol, block in _statement_evidence(snapshots, market_date, cutoff).items():
                evidence[symbol].update(block)
        except Exception as exc:  # noqa: BLE001 - optional DART enrichment must never block the batch.
            logger.warning('Financial statement context unavailable: %s', type(exc).__name__)
    return {
        symbol: {
            'schema_version': 'krx_financial_context_v1',
            'authority': 'advisory_only',
            **facts,
        }
        for symbol, facts in evidence.items()
        if facts
    }


def without_financial_context(item: dict) -> dict:
    policy = _dict(item.get('signal_decider_policy'))
    if 'financial_context' not in policy:
        return item
    return {
        **item,
        'signal_decider_policy': {k: v for k, v in policy.items() if k != 'financial_context'},
    }
