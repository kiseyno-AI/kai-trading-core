"""Prospective KRX WAIT paper comparisons. No score, order or prompt path."""

import math
import re
from collections import Counter
from datetime import date, timedelta

from app.agent_context.roles import (
    SHORT_TERM_DECIDER_AGENT_NAME,
    SIGNAL_DECIDER_AGENT_NAME,
)
from app.analytics.monitor_learning import _aware, _digest, _number
from app.analytics.weekly_forward_trial import _observed_no_entry, session_dates
from app.analytics.weekly_opportunity_review import _cohort, _identity
from app.analytics.weekly_portfolio_replay import (
    _quote,
    exclusion_reason,
    replay_exclusion,
)
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR

HORIZONS = {SHORT_TERM_DECIDER_AGENT_NAME: 1, SIGNAL_DECIDER_AGENT_NAME: 3}
_COUNTS = {
    'blocked',
    'ambiguous_plan',
    'missing_forecast',
    'research_hold',
    'eligible',
    'removed',
    'exploratory_removed',
    'no_entry',
    'missing_observation',
    'unverified_entry',
    'unverified_exit',
    'late_tracking',
    'gap',
    'open_at_horizon',
    'closed',
    'right_censored',
    'incomplete_replay',
}
_PAIR = {'baseline_pct', 'candidate_pct', 'stress_baseline_pct', 'stress_candidate_pct'}


def unavailable(week_start: date, status: str) -> dict:
    return {
        'schema_version': 'krx_decider_shadow_v1',
        'week_start': str(week_start),
        'status': status,
        'advisory_only': True,
        'promotion_allowed': False,
        'comparisons': [],
        'missing_preopen_days': 0,
        'source_sha256': {},
    }


def _prior(week: date, review: dict):
    sealed = _aware(review['sealed_at_kst'])
    if (
        week.weekday()
        or review['week_start'] != str(week - timedelta(days=7))
        or review['schema_version'] != 'krx_numeric_review_v2'
        or review['advisory_only'] is not True
        or sealed.date() < week - timedelta(days=2)
        or sealed >= CALENDAR.session_open(str(session_dates(week)[0]))
    ):
        raise ValueError('Expected the preceding preopen numeric report')
    return sealed


def _match(groups: list[dict], symbol: str, horizon: int, day: date, source: str) -> dict | None:
    matches = [g for g in groups if g['horizon'] == horizon and symbol in g['evidence']]
    if not matches:
        return None
    (group,) = matches
    item, shadow = group['evidence'][symbol], group['shadow']
    included = symbol in shadow['buy']
    if (
        group['market'] not in ('KOSPI', 'KOSDAQ')
        or group['status'] not in ('hold', 'review')
        or shadow['advisory_only'] is not True
        or shadow['entry_day'] != str(day)
        or shadow['exit_day'] != str(CALENDAR.sessions_window(str(day), horizon)[-1].date())
        or item['as_of'] != source
        or item['horizon_days'] != horizon
        or item['status'] != ('paper_candidate' if included and group['status'] == 'review' else 'hold')
        or _number(item['predicted_net_pct']) is None
    ):
        raise ValueError('Mismatched preopen numeric evidence')
    return {'market': group['market'], 'reviewed': group['status'] == 'review', 'included': included, 'evidence': item}


def freeze_decider_shadow(*, day: date, previous_review: dict, snapshot: dict, groups: list[dict], captured_at) -> dict:
    """Seal the preopen intersection, including explicit missing-forecast records."""
    sealed = _prior(day - timedelta(days=day.weekday()), previous_review)
    captured, preopen = _aware(captured_at), _aware(snapshot['captured_at'])
    opening = CALENDAR.session_open(str(day))
    if not (opening - timedelta(hours=2) <= preopen <= captured < opening and sealed <= captured):
        raise ValueError('Missed numeric preopen window')
    source = str(CALENDAR.previous_session(str(day)).date())
    plans = []
    seen = set()
    for plan in snapshot['plans']:
        key, role, symbol = _identity(plan)
        if key in seen or plan['market_date'] != str(day) or plan['source_market_date'] != source:
            raise ValueError('Conflicting preopen decision')
        seen.add(key)
        if not plan.get('ambiguous_plan_count') and not (
            _aware(plan['observed_at']) <= _aware(plan['as_of']) <= preopen
            and re.fullmatch('[0-9a-f]{64}', plan['decision_fingerprint'] or '')
        ):
            raise ValueError('Unverified decision freeze')
        plans.append({'plan': plan, 'forecast': _match(groups, symbol, HORIZONS[role], day, source)})
    return {
        'schema_version': 'krx_decider_preopen_v1',
        'advisory_only': True,
        'promotion_allowed': False,
        'day': str(day),
        'captured_at': captured.isoformat(),
        'preopen_sha256': _digest(snapshot),
        'preopen_at': preopen.isoformat(),
        'prior_sha256': _digest(previous_review),
        'plans': plans,
    }


def _outcome(plan, watch, row, opening, closing):
    if not row or not watch:
        return 'missing_observation'
    observed = _aware(plan['observed_at'])
    for item in (watch, row):
        if (
            _identity(item) != _identity(plan)
            or item['market_date'] != plan['market_date']
            or item['source_market_date'] != plan['source_market_date']
            or _aware(item['observed_at']) != observed
            or _aware(item['tracking_started_at']) < observed
        ):
            raise ValueError('Conflicting archived decision')
        if _aware(item['tracking_started_at']) > opening + timedelta(seconds=60):
            return 'late_tracking'
        if item.get('retrospective'):
            return 'gap'
    if row['coverage'] != 'complete' or row.get('input_drift'):
        return 'gap'
    if (
        row['status'] == 'pending'
        and not row.get('entry')
        and not watch.get('ask_entry')
        and _observed_no_entry(row, {'last_ask_minutes': 15})
    ):
        return 'no_entry'
    entry = row.get('entry') or {}
    if (
        row.get('quantity_source') not in ('core_frozen_quantity', 'stored_planned_quantity')
        or entry.get('quantity_source') != row['quantity_source']
        or entry.get('kind') != 'ask'
        or entry.get('liquidity_verified') is not True
    ):
        return 'unverified_entry'
    if row['status'] == 'open':
        return 'open_at_horizon'
    if (
        not row.get('exit')
        or _aware(row['exit']['price_received_at']) > closing
        or exclusion_reason(row, week_start=opening.date() - timedelta(days=opening.weekday()))
        not in (None, 'unknown_score')
    ):
        return 'unverified_exit'
    return 'closed'


def _open_mark(rows, day, panel):
    """Gross marks only for confirmed open ask simulations still visible at cutoff."""
    if not rows or panel is None or panel.empty:
        return None
    marks = panel.loc[panel.day.eq(day) & panel.available.eq(True) & panel.volume.gt(0)]
    cost = change = 0
    for row in rows:
        event = row['entry']
        values = marks.loc[marks.symbol.eq(row['symbol']), 'close']
        quote = _quote(event)
        buy, quantity = _number(event['price']), _number(row['filled_quantity'])
        close = _number(values.iloc[0]) if len(values) == 1 else None
        if (
            event['execution_model'] != 'top_ask_simulation'
            or row.get('exit')
            or _aware(quote.as_of).date().isoformat() != row['market_date']
            or _aware(row['tracking_started_at']) > quote.as_of
            or type(quote.size) is not int
            or not buy
            or buy <= 0
            or not close
            or close <= 0
            or not quantity
            or quantity != _number(event['quantity'])
            or quantity != quantity.to_integral_value()
            or not 0 < quantity <= quote.size
        ):
            return None
        cost += buy * quantity
        change += (close - buy) * quantity
    return round(float(100 * change / cost), 6)


def _compare_role(week, days, index, role, plans, sessions, panel):
    horizon, day = HORIZONS[role], days[index]
    opening = CALENDAR.session_open(str(day))
    counts = Counter()
    result = {
        'decision_agent_name': role,
        'entry_day': str(day),
        'horizon': horizon,
        'counts': counts,
        'status': 'no_entry',
        'pair': None,
        'exploratory_pair': None,
        'unrealized_open_gross_pct': None,
    }
    items = [item for item in plans if item['plan']['decision_agent_name'] == role]
    if not items:
        return result
    censored = index + horizon > len(days)
    window = sessions[index : index + horizon]
    watches, ledger = _cohort(window, week)
    closing = CALENDAR.session_close(window[-1]['market_date'])
    closed, opened, excluded, exploratory = [], [], set(), set()
    for item in items:
        plan, forecast = item['plan'], item['forecast']
        key, _, _ = _identity(plan)
        if plan.get('ambiguous_plan_count'):
            counts['ambiguous_plan'] += 1
            continue
        if plan['eligibility'] == 'blocked':
            counts['blocked'] += 1
            continue
        if (
            plan['eligibility'] != 'monitor_candidate'
            or plan['blocking_codes'] != []
            or plan['execution'] not in ('awaiting_trigger', 'delegated_for_exec_agent_sizing', 'planned')
        ):
            raise ValueError('Unrecognized preopen gate')
        counts['eligible'] += 1
        if forecast is None:
            counts['missing_forecast'] += 1
        else:
            if not forecast['reviewed']:
                counts['research_hold'] += 1
            if not forecast['included']:
                counts['exploratory_removed'] += 1
                exploratory.add(int(key))
                if forecast['reviewed']:
                    counts['removed'] += 1
                    excluded.add(int(key))
        outcome = 'right_censored' if censored else _outcome(plan, watches.get(key), ledger.get(key), opening, closing)
        counts[outcome] += 1
        if outcome == 'closed':
            closed.append(ledger[key])
        elif outcome == 'open_at_horizon' and any(
            str(r['decision_snapshot_id']) == key for r in window[-1]['paper_trades']
        ):
            opened.append(ledger[key])
    if opened and len(opened) == counts['open_at_horizon']:
        result['unrealized_open_gross_pct'] = _open_mark(opened, days[index + horizon - 1], panel)
    # Never improve the selection by dropping unknown paths, even for excluded names.
    if counts['ambiguous_plan'] or counts['eligible'] != counts['closed'] + counts['no_entry']:
        return dict(result, status='right_censored' if censored else 'unresolved')
    if not closed:
        return result
    keys = {row['decision_snapshot_id'] for row in closed}

    def replay(removed):
        return replay_exclusion(
            closed, excluded_ids=keys & removed, week_start=week, starting_cash_krw=10_000_000, extra_cost_bps=100
        )

    try:
        pair = replay(excluded)
        exploratory_pair = replay(exploratory) if counts['research_hold'] else None
    except ValueError:
        counts['incomplete_replay'] += 1
        return dict(result, status='unresolved')
    return dict(result, status='measured', pair=pair, exploratory_pair=exploratory_pair)


def compare_decider_shadow(
    *, week_start: date, previous_review: dict | None, snapshots: dict[str, dict], sessions: list[dict], panel=None
) -> dict:
    """Each daily role is an independent fixed-cash experiment. Never compound overlapping windows."""
    if previous_review is None:
        return unavailable(week_start, 'missing_prior')
    _prior(week_start, previous_review)
    days = session_dates(week_start)
    if [s['market_date'] for s in sessions] != list(map(str, days)) or snapshots.keys() - set(map(str, days)):
        raise ValueError('Expected the exact KRX week')
    result = unavailable(week_start, 'missing_preopen' if not snapshots else 'no_entry')
    result['missing_preopen_days'] = len(days) - len(snapshots)
    result['source_sha256'] = {
        'prior': _digest(previous_review),
        'snapshots': _digest(snapshots),
        'sessions': _digest(sessions),
    }
    for index, day in enumerate(days):
        snapshot = snapshots.get(str(day))
        if snapshot is None:
            continue
        if (
            snapshot['day'] != str(day)
            or snapshot['prior_sha256'] != result['source_sha256']['prior']
            or _aware(snapshot['captured_at']) >= CALENDAR.session_open(str(day))
        ):
            raise ValueError('Unverified preopen day')
        # Unknown gates cannot be excluded retroactively to improve the result.
        frozen_keys = {_identity(item['plan'])[0] for item in snapshot['plans']}
        cutoff = _aware(snapshot['preopen_at'])
        for row in sessions[index]['observations'] + sessions[index]['paper_trades']:
            if (
                row['market_date'] == str(day)
                and _aware(row['observed_at']) <= cutoff
                and _identity(row)[0] not in frozen_keys
            ):
                raise ValueError('Unrepresented preopen gate')
        for role in HORIZONS:
            comparison = _compare_role(week_start, days, index, role, snapshot['plans'], sessions, panel)
            result['comparisons'].append(comparison)
    states = {row['status'] for row in result['comparisons']}
    if 'measured' in states:
        result['status'] = 'measured'
    elif states - {'no_entry'}:
        result['status'] = 'unresolved'
    return result


def assert_summary_safe(result: dict) -> None:
    """Allow only bounded aggregate counters, returns, exchange dates and evidence hashes."""
    template = unavailable(date.min, 'unavailable')
    if (
        set(result) != set(template)
        or result['schema_version'] != template['schema_version']
        or result['advisory_only'] is not True
        or result['promotion_allowed'] is not False
        or result['status']
        not in (
            'missing_prior',
            'missing_preopen',
            'unavailable',
            'integrity_error',
            'no_entry',
            'unresolved',
            'measured',
        )
        or type(result['missing_preopen_days']) is not int
        or not 0 <= result['missing_preopen_days'] <= 5
        or not isinstance(result['comparisons'], list)
        or len(result['comparisons']) > 10
        or result['source_sha256'].keys() - {'prior', 'snapshots', 'sessions'}
        or not all(re.fullmatch('[a-f0-9]{64}', digest) for digest in result['source_sha256'].values())
    ):
        raise ValueError('Unsafe shadow summary')
    week = date.fromisoformat(result['week_start'])
    if week.weekday() or str(week) != result['week_start']:
        raise ValueError('Invalid week')
    for row in result['comparisons']:
        mark = row.get('unrealized_open_gross_pct')
        if mark is not None and (type(mark) not in (int, float) or not math.isfinite(mark)):
            raise ValueError('Invalid unrealized return')
        if (
            set(row)
            != {
                'decision_agent_name',
                'entry_day',
                'horizon',
                'counts',
                'status',
                'pair',
                'exploratory_pair',
                'unrealized_open_gross_pct',
            }
            or row['entry_day'] not in {str(day) for day in session_dates(week)}
            or type(row['horizon']) is not int
            or row['decision_agent_name'] not in HORIZONS
            or row['horizon'] != HORIZONS[row['decision_agent_name']]
            or row['status'] not in ('measured', 'no_entry', 'unresolved', 'right_censored')
            or row['counts'].keys() - _COUNTS
            or any(type(v) is not int or not 0 <= v <= 10000 for v in row['counts'].values())
        ):
            raise ValueError('Unsafe shadow comparison')
        for pair in (row['pair'], row['exploratory_pair']):
            if pair is not None and (
                set(pair) != _PAIR or not all(type(v) in (int, float) and math.isfinite(v) for v in pair.values())
            ):
                raise ValueError('Unsafe paired replay')
