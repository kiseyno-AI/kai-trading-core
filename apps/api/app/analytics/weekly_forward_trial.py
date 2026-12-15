"""Prospective shadow comparison for one frozen KRX WAIT exclusion."""

from datetime import date, datetime, timedelta
import re

from app.analytics.monitor_learning import _aware, _digest, _number
from app.analytics.weekly_opportunity_review import _cohort, _identity
from app.analytics.weekly_portfolio_replay import replay_exclusion
from app.market.session import KRX_EXCHANGE_CALENDAR, get_krx_exchange_calendar_day
from app.orders.entry_pattern_entry_score import ENTRY_SELECTION_POLICY_FINGERPRINT, ENTRY_SELECTION_POLICY_VERSION


class TrialError(ValueError):
    """Fixed diagnostic text safe for the private scheduler."""


def protocol(now: datetime, agent_hash: str) -> dict:
    now = _aware(now)
    if not re.fullmatch('[0-9a-f]{64}', agent_hash):
        raise TrialError('Expected agent contract digest')
    return {
        'schema': 'krx_wait_forward_v1', 'authority': 'offline_research_only', 'promotion_allowed': False,
        'registered_at': now.isoformat(), 'first_week': (now.date() + timedelta(days=7 - now.weekday())).isoformat(),
        'policy': ENTRY_SELECTION_POLICY_VERSION, 'policy_fingerprint': ENTRY_SELECTION_POLICY_FINGERPRINT,
        'agent_contract_sha256': agent_hash, 'role': 'signal-decider', 'exclude_reason': 'extended_entry_price',
        'cash_krw': 10_000_000, 'extra_cost_bps': 100, 'min_changed_weeks': 8,
        'min_mean_edge_pp': 0.05, 'max_weekly_lag_pp': 1.0, 'max_drawdown_pct': 3.0,
        'max_start_delay_s': 60, 'last_ask_minutes': 15,
    }


def session_dates(week: date) -> list[date]:
    days = [week + timedelta(days=i) for i in range(5)]
    return [day for day in days if get_krx_exchange_calendar_day(day).is_open]


def _observed_no_entry(row: dict, contract: dict) -> bool:
    ask = row.get('channel_events', {}).get('ask') or {}
    if (ask.get('kind') != 'ask' or type(ask.get('size')) is not int or ask['size'] <= 0
            or (_number(ask.get('price')) or 0) <= 0):
        return False
    moment, received = _aware(ask['price_as_of']), _aware(ask['price_received_at'])
    close = KRX_EXCHANGE_CALENDAR.session_close(row['market_date'])
    return (close - timedelta(minutes=contract['last_ask_minutes']) <= moment <= received <= close
            and received - moment <= timedelta(seconds=30))


def compare(contract: dict, report: dict, sessions: list[dict], snapshots: dict[str, dict]) -> dict:
    """Evaluate preopen Core monitor membership, never infer live permission from daily audits."""
    week = date.fromisoformat(report['week_start'])
    days = [d.isoformat() for d in session_dates(week)]
    sources = report['source_sha256']
    if (report['schema_version'] != 'weekly_opportunity_review_v1'
            or report['authority'] != contract['authority'] or report['promotion_allowed'] is not False
            or report['assumptions']['simulated_starting_cash_krw'] != contract['cash_krw']
            or sources['sessions'] != _digest(sessions)
            or not all(re.fullmatch('[a-f0-9]{64}', sources[k])
                       for k in ('exec', 'monitor_learning', 'audit_export', 'audits', 'plans'))
            or [s['market_date'] for s in sessions] != days):
        raise TrialError('Mismatched weekly review')
    watches, ledger = _cohort(sessions, week)
    result: dict = dict(pair=None, removed_ids=[], cohort_ids=[], reason=None)
    registered = _aware(contract['registered_at'])
    cases = {c['decision_snapshot_id']: c for c in report['cases']}
    if len(cases) != len(report['cases']) or set(cases) != watches.keys() | ledger.keys():
        raise TrialError('Mismatched review cases')
    for snapshot in snapshots.values():
        if snapshot['agent_contract_sha256'] != contract['agent_contract_sha256']:
            return dict(result, reason='contract_drift')
        for plan in snapshot['plans']:
            if plan.get('ambiguous_plan_count'):
                continue
            if (_aware(plan['observed_at']) > registered and any(
                    plan[k] is not None and plan[k] != contract[k] for k in ('policy', 'policy_fingerprint'))):
                return dict(result, reason='contract_drift')
    if set(snapshots) != set(days):
        return dict(result, reason='missing_preopen')
    if (report['all_live_export'].get('unattributed_fills') is not False or report['unmatched_audit_groups']):
        return dict(result, reason='unmatched_evidence')
    seen: set[str] = set()
    trades = []
    for day, snapshot in snapshots.items():
        cutoff = _aware(snapshot['captured_at'])
        for plan in snapshot['plans']:
            key, role, symbol = _identity(plan)
            if key in seen or plan['market_date'] != day or plan['source_market_date'] >= day:
                raise TrialError('Conflicting preopen decision')
            seen.add(key)
            observed = _aware(plan['observed_at'])
            if observed <= registered:
                continue
            if plan.get('ambiguous_plan_count'):
                return dict(result, reason='ambiguous_plan')
            if not observed <= _aware(plan['as_of']) <= cutoff:
                raise TrialError('Unproven plan timestamp')
            if plan['eligibility'] == 'blocked':
                continue
            if (plan['eligibility'] != 'monitor_candidate' or plan['blocking_codes'] != []
                    or plan['execution'] not in ('awaiting_trigger', 'delegated_for_exec_agent_sizing', 'planned')):
                return dict(result, reason='unknown_gate')
            if not plan['policy'] or not plan['policy_fingerprint']:
                return dict(result, reason='unknown_policy')
            result['cohort_ids'].append(key)
            if not re.fullmatch('[0-9a-f]{64}', plan['decision_fingerprint'] or '') or not plan['wait_reason']:
                return dict(result, reason='unknown_decision')
            row = ledger.get(key)
            watch = watches.get(key)
            if not row or not watch:
                return dict(result, reason='missing_observation')
            case = cases[key]
            final = case['plan']
            if (_identity(case) != (key, role, symbol) or case['market_date'] != day
                    or (final and final['decision_fingerprint'] != plan['decision_fingerprint'])):
                raise TrialError('Changed decision')
            for source in (row, watch):
                if (_identity(source) != (key, role, symbol) or source['market_date'] != day
                        or source['source_market_date'] != plan['source_market_date']
                        or _aware(source['observed_at']) != observed
                        or _aware(source['tracking_started_at']) < observed):
                    raise TrialError('Observation mismatch')
            latest = KRX_EXCHANGE_CALENDAR.session_open(day) + timedelta(seconds=contract['max_start_delay_s'])
            if _aware(row['tracking_started_at']) > latest:
                return dict(result, reason='late_tracking')
            if (row['status'] == 'pending' and row['coverage'] == 'complete' and not row.get('entry')
                    and not watch.get('ask_entry') and not row.get('retrospective')):
                if not _observed_no_entry(row, contract):
                    return dict(result, reason='missing_ask')
                continue
            if (row.get('quantity_source') not in ('core_frozen_quantity', 'stored_planned_quantity')
                    or (row.get('entry') or {}).get('quantity_source') != row['quantity_source']):
                return dict(result, reason='unverified_entry')
            trades.append(row)
            if role == contract['role'] and plan['wait_reason'] == contract['exclude_reason']:
                result['removed_ids'].append(key)
    # Late decisions are outside the frozen universe. An earlier unobserved gate is a gap.
    if any(k not in seen and registered < _aware(w['observed_at']) <= _aware(snapshots[w['market_date']]['captured_at'])
           for k, w in (watches | ledger).items() if w['market_date'] in snapshots):
        return dict(result, reason='missing_gate')
    if not trades:
        return dict(result, reason='no_entry')
    try:
        pair = replay_exclusion(trades, excluded_ids=set(map(int, result['removed_ids'])),
                                week_start=week, starting_cash_krw=contract['cash_krw'],
                                extra_cost_bps=contract['extra_cost_bps'])
    except ValueError:
        return dict(result, reason='incomplete_replay')
    return dict(result, pair=pair)


def verdict(contract: dict, history: list[dict]) -> dict:
    """Fixed-notional weekly returns. A stop ends the shadow arm permanently."""
    result: dict = dict(state='collecting', promotion_allowed=False, selected='baseline',
                        changed_weeks=0, incomplete_weeks=0, stop_reason=None)
    edges: list[float] = []
    stressed_edges: list[float] = []
    total = stress_total = peak = stress_peak = 0.0
    window_total = window_stress = 0.0
    for record in history:
        if record['reason'] == 'contract_drift':
            return dict(result, state='rolled_back', stop_reason='contract_drift')
        pair = record['pair']
        if pair is None:
            if record['reason'] != 'no_entry':
                result['incomplete_weeks'] += 1
                edges.clear()
                stressed_edges.clear()
                window_total = window_stress = 0.0
                result['changed_weeks'] = 0
            continue
        edge = round(pair['candidate_pct'] - pair['baseline_pct'], 6)
        stress_edge = round(pair['stress_candidate_pct'] - pair['stress_baseline_pct'], 6)
        total += pair['candidate_pct']
        stress_total += pair['stress_candidate_pct']
        window_total += pair['candidate_pct']
        window_stress += pair['stress_candidate_pct']
        peak, stress_peak = max(peak, total), max(stress_peak, stress_total)
        if record['removed_ids']:
            edges.append(edge)
            stressed_edges.append(stress_edge)
            result['changed_weeks'] += 1
        if min(edge, stress_edge) <= -contract['max_weekly_lag_pp']:
            return dict(result, state='rolled_back', stop_reason='weekly_lag')
        if round(max(peak - total, stress_peak - stress_total), 6) >= contract['max_drawdown_pct']:
            return dict(result, state='rolled_back', stop_reason='drawdown')
    if len(edges) < contract['min_changed_weeks']:
        return dict(result, state='hold') if result['incomplete_weeks'] else result
    # Drop the most favorable week in each series. This is sensitivity, not a confidence interval.
    robust_edge = round(min((sum(v) - max(v)) / (len(v) - 1) for v in (edges, stressed_edges)), 9)
    ready = robust_edge >= contract['min_mean_edge_pp'] and min(window_total, window_stress) > 0
    return dict(result, state='ready_for_review' if ready else 'hold', leave_best_out_pp=round(robust_edge, 6))
