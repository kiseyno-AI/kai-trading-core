"""Offline WAIT selection study. Compare matched paper baskets, never broker fills."""

import argparse
import json
import math
from collections import defaultdict, deque
from datetime import date

import pandas as pd
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.analytics.decider_shadow import HORIZONS
from app.analytics.numeric_costs import ADDITIONAL_STRESS_BPS, REFERENCE
from app.analytics.numeric_panel import load_numeric_panel
from app.analytics.signal_evaluation import paired_net_summary
from app.db_models import SignalDeciderDecisionSnapshot as Decision
from app.db_models import SymbolIndustryProfile as Industry
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR
from app.market.symbol_codes import is_canonical_krx_short_code

SLOTS = 5


def compare_baskets(candidates: list[tuple[int, str | None, bool | None]], gross: dict[int, float]) -> dict:
    """Inputs are ranked (snapshot ID, business line, warning) and simple returns by ID."""
    if len({key for key, _, _ in candidates}) != len(candidates):
        raise ValueError('Duplicate snapshot in ranking')
    reserve: dict[str, deque[int]] = defaultdict(deque)
    for key, line, warning in candidates[SLOTS:]:
        if line and line != 'other' and warning is False:
            reserve[line].append(key)
    top = candidates[:SLOTS]
    baseline = [key for key, _, _ in top]
    screened = []
    for key, line, warning in top:
        if warning is True:
            screened.append(reserve[line].popleft() if line and reserve[line] else None)
        else:
            screened.append(key)

    result = {
        'baseline': baseline,
        'screened': screened,
        'candidates': len(candidates),
        'unknown': sum(flag is None for _, _, flag in candidates),
        'baseline_bps': None,
        'screened_bps': None,
        'delta_bps': None,
        'matched_delta_bps': None,
        'stress_delta_bps': None,
        'cash_bps': None,
        'replacement_bps': None,
    }
    if not baseline or any(
        key not in gross or not math.isfinite(gross[key]) or gross[key] <= -1
        for key in baseline + screened
        if key is not None
    ):
        return result

    def net(key, multiplier):
        return ((1 + gross[key]) * multiplier - 1) * 10_000 / SLOTS if key is not None else 0.0

    normal = REFERENCE.multiplier()
    stress = REFERENCE.multiplier(ADDITIONAL_STRESS_BPS)
    pairs = list(zip(baseline, screened, strict=True))
    cash = sum(-net(a, normal) for a, b in pairs if b is None)
    replacements = sum(net(b, normal) - net(a, normal) for a, b in pairs if b is not None)
    base_net = sum(net(a, normal) for a in baseline)
    screened_net = sum(net(b, normal) for b in screened)
    invested = sum(b is not None for b in screened)
    result.update(
        baseline_bps=base_net,
        screened_bps=screened_net,
        matched_delta_bps=screened_net - base_net * (invested / len(baseline)),
        delta_bps=cash + replacements,
        cash_bps=cash,
        replacement_bps=replacements,
        stress_delta_bps=sum(net(b, stress) - net(a, stress) for a, b in pairs),
    )
    return result


def _warning(summary, symbol, day):
    if (
        not isinstance(summary, dict)
        or summary.get('symbol') != symbol
        or summary.get('response_contract_valid') is not True
    ):
        return None
    try:
        if date.fromisoformat(summary['market_date']) > day:
            return None
    except (KeyError, TypeError, ValueError):
        return None
    flags = summary.get('risk_flags')
    if not isinstance(flags, list) or not all(isinstance(f, str) and f.strip() for f in flags):
        return None
    codes = {f.partition(':')[0].strip() for f in flags}
    if 'low_earnings_quality' in codes:
        return True
    details = summary.get('details')
    view = details.get('house_view') if isinstance(details, dict) else None
    if not isinstance(view, dict) or view.get('earnings_quality') not in ('good', 'mixed'):
        return None
    if codes.intersection({'cash_flow_missing', 'cash_flow_basis_unknown', 'financials_stale'}):
        return None
    if any(':' not in flag or not flag.partition(':')[0].strip() for flag in flags):
        return None
    return False


def _snapshots(db, days, *, profile_at_close=False):
    statement = select(
        Decision.id,
        Decision.market_date,
        Decision.symbol,
        Decision.agent_name,
        Decision.decision_action,
        Decision.confidence_score_10,
        Decision.conviction_score_10,
        Decision.policy_version,
        Decision.agent_version,
        Decision.created_at,
        Decision.updated_at,
        Decision.feedback_received_at,
    ).where(Decision.market_date.in_(days), Decision.agent_name.in_(HORIZONS))
    cutoffs = {day: CALENDAR.session_open(CALENDAR.next_session(str(day))) for day in days}
    profile_cutoffs = {d: CALENDAR.session_close(str(d)) for d in days} if profile_at_close else cutoffs
    latest = {}
    for row in db.execute(statement):
        known = max(
            pd.to_datetime(t, utc=True) for t in (row.created_at, row.updated_at, row.feedback_received_at) if t
        )
        if known >= cutoffs[row.market_date] or not is_canonical_krx_short_code(row.symbol):
            continue
        key = (row.agent_name, row.market_date, row.symbol)
        if key not in latest or (known, row.id) > latest[key][:2]:
            latest[key] = (known, row.id, row)

    lines = defaultdict(list)
    for profile in db.execute(
        select(
            Industry.symbol,
            Industry.effective_from,
            Industry.created_at,
            Industry.business_line,
        )
        .where(Industry.effective_from <= days[-1])
        .order_by(Industry.effective_from.desc())
    ):
        lines[profile.symbol].append(profile)
    pools = defaultdict(list)
    for (role, day, symbol), (_, _, row) in latest.items():
        scores = (row.confidence_score_10, row.conviction_score_10)
        if row.decision_action != 'wait' or not all(s is not None and 1 <= s <= 10 for s in scores):
            continue
        line = next(
            (
                r.business_line
                for r in lines[symbol]
                if r.effective_from <= day and pd.to_datetime(r.created_at, utc=True) < profile_cutoffs[day]
            ),
            None,
        )
        pools[role, day].append((row, line))
    return pools


def review(db: Session, *, start: date, through: date) -> dict:
    """Rank frozen WAIT snapshots before observing any next-open outcomes."""
    days = list(CALENDAR.sessions_in_range(str(start), str(through)).date)
    if len(days) < 2:
        raise ValueError('Expected at least two KRX sessions')
    pools = _snapshots(db, days)
    bars = load_numeric_panel(db, through=through, sessions=len(days))
    opens = bars.set_index(['day', 'symbol']).open.to_dict()
    roles = {}
    for role, horizon in HORIZONS.items():
        rows = []
        versions: set[tuple[str, str | None]] = set()
        for i, day in enumerate(days):
            pool = pools[role, day]
            if not pool:
                continue
            versions.update((r.policy_version, r.agent_version) for r, _ in pool)
            if len(versions) > 1:
                raise ValueError('Choose a single decider version per role')
            pool.sort(key=lambda pair: (-pair[0].confidence_score_10, -pair[0].conviction_score_10, pair[0].symbol))
            # Extract only this session's admitted requests. Historical payloads can be large.
            summaries = {
                key: summary
                for key, summary in db.execute(
                    select(
                        Decision.id,
                        Decision.request_payload['upstream_summaries']['fundamental-summarizer'],
                    ).where(Decision.id.in_([r.id for r, _ in pool]))
                )
            }
            ranked = [(r.id, line, _warning(summaries.get(r.id), r.symbol, day)) for r, line in pool]
            window = days[i + 1 : i + horizon + 2]
            gross = {}
            if len(window) == horizon + 1:
                for r, _ in pool:
                    path = [opens.get((d, r.symbol)) for d in window]
                    if all(path):
                        gross[r.id] = path[-1] / path[0] - 1
            rows.append(dict(day=str(day), censored=len(window) != horizon + 1, **compare_baskets(ranked, gross)))

        eligible_days = [str(day) for day in days[: -(horizon + 1)]]
        summary = {}
        for name, field in (
            ('net', 'delta'),
            ('stress', 'stress_delta'),
            ('matched', 'matched_delta'),
            ('replacement', 'replacement'),
            ('cash', 'cash'),
        ):
            observed = {r['day']: r[f'{field}_bps'] for r in rows if not r['censored']}
            series = pd.Series(observed, dtype=float).reindex(eligible_days)
            summary[name] = paired_net_summary(series, lag=horizon - 1)
        changed = [
            b
            for row in rows
            if row['delta_bps'] is not None
            for a, b in zip(row['baseline'], row['screened'], strict=True)
            if a != b
        ]
        roles[role] = {
            'horizon': horizon,
            'version': next(iter(versions), None),
            'days': rows,
            'replacements': len(changed) - changed.count(None),
            'cash_instead': changed.count(None),
            **summary,
        }
    return {
        'start': str(start),
        'through': str(through),
        'slots': SLOTS,
        'promotion_allowed': False,
        'costs': REFERENCE.describe(),
        'roles': roles,
    }


def main():
    from app.db import SessionLocal

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', type=date.fromisoformat, required=True)
    parser.add_argument('--through', type=date.fromisoformat, required=True)
    args = parser.parse_args()
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '60s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        result = review(db, start=args.start, through=args.through)
    print(json.dumps(result, allow_nan=False, indent=2))


if __name__ == '__main__':
    main()
