from datetime import date

import pytest

from app.agent_cli.advisory import build_prompt, validate_output
from app.analytics.monitor_learning import _digest
from app.analytics.weekly_opportunity_review import build_review

WEEK = 'weekly-analyst'
DAILY = 'data-integrity-auditor'
DAY = date(2026, 12, 7)


def _weekly():
    day = DAY.isoformat()
    report = build_review(
        week_start=DAY, plans=[], audits=[], starting_cash_krw=10000000,
        execution=dict(by_decision={}, unattributed=False, sha256='a' * 64),
        sessions=[dict(market_date=day, paper_trades=[], observations=[dict(
            decision_snapshot_id=93281, decision_agent_name='signal-decider', symbol='005930',
            market_date=day, source_market_date='2026-12-04', status='touched',
        )])],
    )
    report['source_sha256'].update(monitor_learning='b' * 64, audit_export='c' * 64)
    report['cases'][0]['account'] = 'private-record'
    report['roles']['signal-decider']['blocking_codes'] = {'private-record': 1}
    return dict(report, content_sha256=_digest(report))


def test_weekly_only_projects_aggregates_from_sealed_report():
    report = _weekly()
    prompt = build_prompt(WEEK, DAY, report)
    assert 'trade_only' in prompt and 'weekly.plan_sensitivity' in prompt
    for raw in ('005930', '93281', 'private-record', '10000000', 'content_sha256'):
        assert raw not in prompt
    report['cases'][0]['account'] = 'changed'
    with pytest.raises(ValueError):
        build_prompt(WEEK, DAY, report)


def test_resealed_weekly_report_without_publication_proof_is_rejected():
    report = _weekly()
    report.pop('content_sha256')
    report['source_sha256'].pop('monitor_learning')
    with pytest.raises(ValueError):
        build_prompt(WEEK, DAY, dict(report, content_sha256=_digest(report)))


def _daily():
    timestamp = '2026-12-07 15:02:12.010+00'
    return dict(
        market_date=DAY.isoformat(), bars=2510, counts={'signal-decider': 2},
        runs=[dict(id=7, status='completed', completed_at=timestamp, updated_at=timestamp)],
        status='ok', stage_attention={}, findings={},
        proof_digests={stage: 'a' * 64 for stage in
                       ('agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan')},
    )


def test_final_audit_includes_missing_proof_counts_without_exporting_private_evidence():
    report = _daily()
    assert 'daily.coverage' in build_prompt(DAILY, DAY, report)
    report['proof_digests'].pop('signal_decider')
    report.update(status='review', findings={'missing_proof': ['signal_decider'],
                                             'signal_evidence': ['signal-decider/005930']},
                  stage_attention={'private-path': 'failed'}, prompt='private-prompt')
    prompt = build_prompt(DAILY, DAY, report)
    assert '"signal_evidence": 1' in prompt and '"missing_proof": 1' in prompt
    assert all(raw not in prompt for raw in ('private-', '005930', 'a' * 64, '2026-12-07 15:02'))


@pytest.mark.parametrize('changes', [
    dict(status='waiting'), dict(status='pipeline_missing'), dict(status='review'),
    dict(proof_digests={}), dict(bars=True), dict(counts={'signal-decider': -1}),
    dict(runs=[]), dict(runs=[dict(status='running', completed_at=None)]),
    dict(market_date='2026-12-08'), dict(status='review', findings={'price_scope': 'private-value'}),
])
def test_invalid_or_unfinished_audits_rejected(changes):
    with pytest.raises(ValueError, match='Invalid') as error:
        build_prompt(DAILY, DAY, dict(_daily(), **changes))
    assert 'private-value' not in str(error.value)


def test_audit_rejects_unrecognized_run_and_role_mismatch():
    report = _daily()
    report['runs'][0]['status'] = 'unknown'
    report.update(status='review', findings={'pipeline_status': ['unknown']})
    with pytest.raises(ValueError):
        build_prompt(DAILY, DAY, report)
    with pytest.raises(ValueError):
        build_prompt(DAILY, DAY, _weekly())
    with pytest.raises(ValueError):
        build_prompt(WEEK, DAY, _daily())


@pytest.mark.parametrize('changes', [
    dict(week_start='2026-12-08'), dict(authority='live'), dict(promotion_allowed=True),
    dict(roles={}), dict(schema_version='other'), dict(plan_sensitivity={}),
])
def test_weekly_scope_checked_even_if_resealed(changes):
    report = _weekly()
    report.pop('content_sha256')
    report.update(changes)
    report['content_sha256'] = _digest(report)
    with pytest.raises(ValueError):
        build_prompt(WEEK, date.fromisoformat(report['week_start']), report)


def test_output_binds_only_notes_and_cited_evidence_to_role_and_day():
    output = dict(role=WEEK, market_date=DAY.isoformat(), advisory_only=True,
                  summary='근거 부족', evidence_ids=['weekly.signal-decider'], review_notes=['표본 확인'])
    assert validate_output(WEEK, DAY, output) == output
    for changes in (
        dict(role=DAILY), dict(market_date='2026-12-08'), dict(advisory_only=1), dict(order='buy'),
        dict(summary=' '), dict(summary='a' * 1201), dict(review_notes=['a'] * 5),
        dict(review_notes=[{'action': 'run'}]), dict(evidence_ids=['daily.stages']), dict(evidence_ids=[]),
        dict(evidence_ids=['weekly.signal-decider'] * 2),
    ):
        with pytest.raises(ValueError):
            validate_output(WEEK, DAY, dict(output, **changes))
