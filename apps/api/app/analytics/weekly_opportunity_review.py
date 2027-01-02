"""Private, offline KRX opportunity review. No order or agent-policy authority."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, timedelta
import re

from app.analytics.monitor_learning import _aware, _digest, _number
from app.analytics.weekly_portfolio_replay import exclusion_reason, replay_week
from app.agent_context.model_identity import DECIDER_ROLES
from app.market.symbol_codes import is_canonical_krx_short_code


def _identity(row: dict) -> tuple[str, str, str]:
    key, role, symbol = str(row['decision_snapshot_id']), row['decision_agent_name'], row['symbol']
    if (not re.fullmatch(r'[1-9][0-9]{0,18}', key) or role not in DECIDER_ROLES
            or not is_canonical_krx_short_code(symbol) or symbol != symbol.strip()):
        raise ValueError('Invalid KRX decision identity')
    return key, role, symbol


def _actual(row: dict, execution: dict) -> dict:
    key, role, symbol = _identity(row)
    linked = execution['by_decision'].get(key)
    if linked and (role, symbol, row['source_market_date'], row['market_date']) != (
            linked['decision_agent_name'], linked['symbol'], linked.get('source_market_date'),
            linked.get('target_market_date')):
        raise ValueError('Conflicting Exec decision identity')
    linked = linked or {}
    buys, sells = linked.get('buy_fills', 0), linked.get('sell_fills', 0)
    if buys or sells:
        status = 'both_fills' if buys and sells else 'buy_fill' if buys else 'sell_fill'
    elif linked.get('closed_net_outcome'):
        status = 'realized_entry_family'
    elif execution.get('unattributed_fills', execution['unattributed']):
        status = 'unknown'
    else:
        status = 'no_fill'
    return dict(actual=status, buy_fills=buys, sell_fills=sells,
                closed_net_outcome=linked.get('closed_net_outcome'))


def _touch(watch: dict) -> str:
    if watch.get('ask_entry'):
        return 'ask_in_range'
    if watch.get('ask_touch'):
        return 'ask_touch_only'
    return 'trade_only' if watch.get('status') == 'touched' else 'not_observed'


def _code(value) -> str | None:
    return value if isinstance(value, str) and re.fullmatch(r'[a-zA-Z][a-zA-Z0-9_.-]{0,95}', value) else None


def _score(value) -> float | None:
    number = _number(value)
    return float(number) if number is not None and 0 <= number <= 10 else None


def _plan_snapshot(rows: list[dict], watch: dict) -> dict | None:
    # A later mutation or conflicting accounts cannot establish the historical gate.
    if len(rows) != 1:
        return None
    plan = rows[0]
    at = _aware(plan['updated_at'])
    if at.date().isoformat() > watch['market_date'] or plan['source_market_date'] != watch['source_market_date']:
        return None
    ask = (watch.get('ask_entry') or {}).get('price_received_at')
    selection = plan.get('entry_selection') or {}
    reasons = plan.get('blocking_reasons')
    codes = {_code(reason.get('code')) or 'unknown' for reason in reasons} if isinstance(reasons, list) else {'unknown'}
    return {
        'as_of': at.isoformat(), 'known_by_ask': at <= _aware(ask) if ask else None,
        'eligibility': _code(plan.get('eligibility_status')),
        'execution': _code(plan.get('execution_status')),
        'blocking_codes': sorted(codes), 'entry_score_10': _score(selection.get('entry_score_10')),
        'shadow_score_10': _score(selection.get('shadow_score_10')),
        'pattern': _code(selection.get('pattern_id')), 'selection': _code(selection.get('status')),
        'policy': _code(selection.get('policy_version')),
        'wait_reason': _code(plan.get('wait_reason')),
        'agent_version': _code(plan.get('agent_version')),
        'decision_fingerprint': plan.get('content_fingerprint'),
        'flags': [flag for flag in ('has_data_warnings', 'has_specialist_disagreement')
                  if (plan.get('gate_checks') or {}).get(flag) is True],
    }


def _entry_timing(event: dict, entry: dict, day: str) -> dict[str, int]:
    """Count event occurrences around the paper ask, never infer active authority."""
    count = event['count']
    receipt = entry.get('price_received_at') if entry.get('kind') == 'ask' else None
    at = _aware(receipt) if receipt else None
    if at is None or at.date().isoformat() != day:
        return {'no_entry_ask': count}
    first, last = _aware(event['first_at']), _aware(event['last_at'])
    if last < at:
        return {'before': count}
    if first > at:
        return {'after': count}
    if first == last:
        return {'same_time': count}
    times = [_aware(t) for t in event['event_times']] if 'event_times' in event else [first, last]
    counts = Counter('before' if t < at else 'after' if t > at else 'same_time' for t in times)
    if count > len(times):
        counts['unresolved'] = count - len(times)
    return dict(counts)


def review_cases(*, week_start: date, sessions: list[dict], execution: dict, plans, audits) -> list[dict]:
    plan_index, audit_index = defaultdict(list), defaultdict(list)
    for row in plans:
        plan_index[(_identity(row), row['market_date'])].append(row)
    for row in audits:
        event = {k: row[k] for k in ('event_type', 'reason_code', 'first_at', 'last_at', 'count')}
        if 'event_times' in row:
            event['event_times'] = [_aware(t).isoformat() for t in row['event_times']]
        audit_index[(_identity(row), row['market_date'])].append(event)
    watches, ledger = _cohort(sessions, week_start)
    cases = []
    for key in sorted(watches.keys() | ledger.keys(), key=int):
        paper = ledger.get(key)
        watch = watches.get(key)
        row = paper if paper is not None else watches[key]
        identity = _identity(row)
        _, role, symbol = identity
        day = row['market_date']
        index = (identity, day)
        if watch and watch['market_date'] != day:
            watch = None
        actual = _actual(row, execution)
        cohort = 'carry' if day < week_start.isoformat() else 'new'
        outcome, pct = _paper_result(paper, week_start)
        comparison = None
        if actual['actual'] == 'no_fill' and outcome in {'win', 'loss', 'flat'}:
            comparison = 'unbought_paper_' + outcome
        plan = _plan_snapshot(plan_index[index], watch or row)
        entry = (paper or {}).get('entry') or {}
        if plan:
            plan['known_by_entry'] = bool(
                entry.get('kind') == 'ask' and entry.get('price_received_at')
                and _aware(plan['as_of']) <= _aware(entry['price_received_at'])
            )
        events = [
            {**event, 'entry_timing': _entry_timing(event, entry, day)}
            for event in audit_index[index]
        ]
        cases.append({
            'decision_snapshot_id': key, 'decision_agent_name': role, 'symbol': symbol,
            'market_date': day, 'cohort': cohort, 'touch': _touch(watch) if watch else 'missing_watch',
            'confidence_score_10': _score(row.get('confidence_score_10')),
            'plan': plan, 'exec_events': events,
            'paper': outcome, 'paper_return_pct': pct, 'comparison': comparison, **actual,
        })
    return cases


def _cohort(sessions: list[dict], week_start: date) -> tuple[dict[str, dict], dict[str, dict]]:
    watches: dict[str, dict] = {}
    ledger: dict[str, dict] = {}
    identities: dict[str, tuple[tuple[str, str, str], str]] = {}
    for session in sorted(sessions, key=lambda s: s['market_date']):
        day = date.fromisoformat(session['market_date'])
        if not week_start <= day <= week_start + timedelta(days=4):
            raise ValueError('Session outside requested week')
        for source, index in (('observations', watches), ('paper_trades', ledger)):
            seen = set()
            for row in session[source]:
                identity = _identity(row)
                key = identity[0]
                lineage = (identity, row['source_market_date'])
                if key in seen or identities.setdefault(key, lineage) != lineage:
                    raise ValueError('Duplicate or conflicting decision identity')
                seen.add(key)
                enrolled = date.fromisoformat(row['market_date'])
                if enrolled > day or (source == 'observations' and enrolled != day):
                    raise ValueError('Invalid observation date')
                if source == 'paper_trades':
                    if key in ledger and ledger[key]['market_date'] != row['market_date']:
                        raise ValueError('Conflicting paper cohort')
                    index[key] = row
                else:
                    index.setdefault(key, row)
    return watches, ledger


def _paper_result(row: dict | None, week_start: date) -> tuple[str, float | None]:
    if not row:
        return 'missing', None
    reason = exclusion_reason(row, week_start=week_start)
    if reason not in (None, 'unknown_score'):
        return reason, None
    net = _number(row['realized_net_pnl_krw'])
    capital = _number(row['entry']['price']) * _number(row['filled_quantity'])
    return ('win' if net > 0 else 'loss' if net < 0 else 'flat'), round(float(100 * net / capital), 6)


def _summary(cases: list[dict], floor: float) -> dict:
    retrospective: defaultdict[str, Counter[str]] = defaultdict(Counter)
    timing: defaultdict[str, Counter[str]] = defaultdict(Counter)
    events: Counter[str] = Counter()
    decisions: Counter[str] = Counter()
    for case in cases:
        plan = case['plan'] or {}
        tags = {'plan:' + code for code in plan.get('blocking_codes', [])}
        tags.update('context:' + flag for flag in plan.get('flags', []))
        if plan.get('wait_reason'):
            tags.add('wait:' + plan['wait_reason'])
        decisions.update({e['event_type'] for e in case['exec_events']})
        for event in case['exec_events']:
            timing[event['event_type']].update(event['entry_timing'])
            events[event['event_type']] += event['count']
            if event['event_type'] == 'live_watch_buy_submission_veto':
                tags.add('veto:' + (event['reason_code'] or 'unknown'))
        if case['actual'] == 'no_fill':
            outcome = case['paper'] if case['comparison'] else 'unresolved'
            for tag in tags:
                retrospective[tag][outcome] += 1
    scores = [c['plan']['entry_score_10'] for c in cases if (c['plan'] or {}).get('entry_score_10') is not None]
    distinct = len(set(scores))
    return {
        'decisions': len(cases),
        'entry_scores': {'scored': len(scores), 'distinct': distinct,
                         'constant': len(scores) > 1 and distinct == 1,
                         'at_or_above_floor': sum(score >= floor for score in scores)},
        **{key: dict(Counter(c[key] for c in cases)) for key in ('touch', 'actual', 'paper')},
        'plan_unknown': sum(c['plan'] is None for c in cases),
        'plan_known_by_ask': sum((c['plan'] or {}).get('known_by_ask') is True for c in cases),
        'blocking_codes': dict(Counter(code for c in cases for code in (c['plan'] or {}).get('blocking_codes', []))),
        'exec_event_counts': dict(events), 'exec_event_decisions': dict(decisions),
        'exec_event_entry_timing': {key: dict(value) for key, value in timing.items()},
        'retrospective_flags': {key: dict(value) for key, value in retrospective.items()},
    }


def _plan_sensitivity(cases: list[dict], ledger: dict, *, week_start: date, starting_cash_krw: int) -> dict:
    """Add one excluded strategy group to the same monitor candidate set."""
    selected = []
    additions = defaultdict(list)
    for case in cases:
        plan = case['plan']
        key = case['decision_snapshot_id']
        if not plan or key not in ledger:
            continue
        codes = set(plan['blocking_codes'])
        if plan['eligibility'] == 'monitor_candidate' and not codes:
            selected.append(ledger[key])
        elif plan['eligibility'] == 'blocked' and plan['execution'] == 'planned':
            if codes == {'confidence_below_threshold'}:
                additions[case['decision_agent_name'], 'score_only'].append(ledger[key])
            elif 'entry_pattern_not_matched' in codes and codes <= {'confidence_below_threshold', 'entry_pattern_not_matched'}:
                additions[case['decision_agent_name'], 'pattern_and_score'].append(ledger[key])

    def simulate(extra):
        result = replay_week(selected + extra, week_start=week_start, starting_cash_krw=starting_cash_krw)
        return {'additional_cases': len(extra), 'eligible_count': result['eligible_count'],
                'excluded_counts': result['excluded_counts'], **result['scenarios']['all_eligible']}

    return {
        'monitor_candidates': simulate([]),
        **{f'{role}:{rule}': simulate(additions[role, rule])
           for role in sorted(DECIDER_ROLES) for rule in ('score_only', 'pattern_and_score')},
    }


def build_review(*, week_start: date, sessions: list[dict], execution: dict, plans, audits,
                 starting_cash_krw: int, baseline_min_score: float = 6.0) -> dict:
    cases = review_cases(week_start=week_start, sessions=sessions, execution=execution, plans=plans, audits=audits)
    _, ledger = _cohort(sessions, week_start)
    new = [c for c in cases if c['cohort'] == 'new']
    known = [c for c in new if c['plan'] and c['plan']['known_by_entry']]
    saved_scores = {c['decision_snapshot_id']: c['plan'] for c in known}
    trades = [
        dict(ledger[key], entry_score_10=saved_scores.get(key, {}).get('entry_score_10'),
             shadow_score_10=saved_scores.get(key, {}).get('shadow_score_10'))
        for c in new if (key := c['decision_snapshot_id']) in ledger
    ]
    keys = {c['decision_snapshot_id'] for c in cases}
    return {
        'schema_version': 'weekly_opportunity_review_v1', 'week_start': week_start.isoformat(),
        'authority': 'offline_research_only', 'promotion_allowed': False,
        'source_sha256': {'sessions': _digest(sessions), 'exec': execution['sha256'],
                          'audits': _digest(audits), 'plans': _digest(plans)},
        'all_live_export': {k: v for k, v in execution.items()
                            if k in ('orders', 'fills', 'unattributed', 'unattributed_fills')},
        'unmatched_exec_decisions': {k: v for k, v in execution['by_decision'].items() if k not in keys},
        'unmatched_audit_groups': len(audits) - sum(len(c['exec_events']) for c in cases),
        'roles': {role: _summary([c for c in new if c['decision_agent_name'] == role], baseline_min_score)
                  for role in sorted(DECIDER_ROLES)},
        'carry': _summary([c for c in cases if c['cohort'] == 'carry'], baseline_min_score),
        'assumptions': {
            'simulated_starting_cash_krw': starting_cash_krw, 'score_floor': baseline_min_score,
            'starting_positions': 'empty', 'scope': 'verified_closed_new_cohort_only',
            'plan_timing': 'known_by_recorded_ask_entry_only',
            'end_of_day_diagnostic': 'retrospective_only_may_include_post_exit_updates',
            'limitations': ['closed_sample_selection_bias', 'no_live_authority_or_fill_guarantee',
                            'no_queue_impact_or_reservations', 'hindsight_is_not_an_optimum_or_forecast'],
        },
        'score_sensitivity': {
            field: replay_week(trades, week_start=week_start, starting_cash_krw=starting_cash_krw,
                               baseline_min_score=baseline_min_score, score_field=field)
            for field in ('confidence_score_10', 'entry_score_10', 'shadow_score_10')
        },
        'plan_sensitivity': _plan_sensitivity(known, ledger, week_start=week_start, starting_cash_krw=starting_cash_krw),
        'end_of_day_diagnostic': _plan_sensitivity(new, ledger, week_start=week_start, starting_cash_krw=starting_cash_krw),
        'cases': cases,
    }
