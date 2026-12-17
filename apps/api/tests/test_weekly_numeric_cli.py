"""Only completed, verified research summaries may reach the weekly reviewer."""

import json
from datetime import date, datetime, timedelta

import pytest

from app.analytics.monitor_learning import _digest
from app.internal import weekly_numeric_review as cli
from app.market.clock import KST

WEEK = date(2026, 12, 21)  # Christmas Friday is closed.
READY = datetime(2026, 12, 26, 9, tzinfo=KST)


def report(status='hold'):
    return {
        'schema_version': 'krx_numeric_review_v1',
        'week_start': WEEK.isoformat(),
        'advisory_only': True,
        'source_sha256': 'a' * 64,
        'private_rows': ['private'],
        'summary': {
            'status': status,
            'tested': 8,
            'reviewable': 0,
            'results': [
                {
                    'market': 'KOSPI',
                    'horizon': 1,
                    'features': ['r5'],
                    'status': 'hold',
                    'oos_r2': -0.03,
                }
            ],
        },
    }


def run(directory, **kwargs):
    return cli.run_review(output_dir=directory, **{'week_start': WEEK, 'now': READY, **kwargs})


def test_completed_week_seals_and_reuses_only_its_verified_summary(tmp_path, monkeypatch):
    calls = []

    def compute(week, through, previous_review):
        assert previous_review is None
        calls.append((week, through))
        return report()

    monkeypatch.setattr(cli, '_compute', compute)
    out = tmp_path / 'numeric'
    assert run(out)['status'] == 'created'
    full, brief = out / '2026-12-21.json', out / '2026-12-21.summary.json'
    assert out.stat().st_mode & 0o777 == 0o700
    assert full.stat().st_mode & 0o777 == brief.stat().st_mode & 0o777 == 0o600
    body = json.loads(full.read_bytes())
    assert body.pop('content_sha256') == _digest(body)
    assert body['sealed_at_kst'] == READY.isoformat()
    summary = json.loads(brief.read_bytes())
    assert summary.pop('content_sha256') == _digest(summary)
    assert summary['report_sha256'] == _digest(body)
    assert summary['summary'] == report()['summary']
    assert 'private' not in brief.read_text()
    original = full.read_bytes()
    assert run(out)['status'] == 'reused'
    brief.unlink()
    assert run(out)['status'] == 'reused'
    assert brief.is_file() and full.read_bytes() == original
    assert calls == [(WEEK, date(2026, 12, 24))]


def test_missing_week_can_be_rechecked_without_erasing_evidence(tmp_path, monkeypatch):
    incomplete = report('insufficient')
    docs = iter([incomplete, incomplete, report()])
    monkeypatch.setattr(cli, '_compute', lambda *args: next(docs))
    assert run(tmp_path)['status'] == 'insufficient'
    assert run(tmp_path)['status'] == 'insufficient'
    saved = list(tmp_path.glob('*.json'))
    assert len(saved) == 1 and _digest(incomplete) in saved[0].name
    original = saved[0].read_bytes()
    assert run(tmp_path)['status'] == 'created'
    assert saved[0].read_bytes() == original


def test_previous_week_is_verified_before_reuse_and_is_not_recreated(tmp_path, monkeypatch):
    prior = dict(report(), week_start='2026-12-14', sealed_at_kst='2026-12-19T09:00:00+09:00')
    path = cli.save_artifact(prior, tmp_path / '2026-12-14.json')
    inputs = []

    def compute(week, through, previous_review):
        inputs.append(previous_review)
        return report()

    monkeypatch.setattr(cli, '_compute', compute)
    original = path.read_bytes()
    path.write_bytes(original.replace(b'private_rows', b'altered_rows'))
    with pytest.raises(ValueError):
        run(tmp_path)
    assert not inputs
    path.write_bytes(original)
    assert run(tmp_path)['status'] == 'created'
    assert inputs == [prior]
    path.unlink()
    assert run(tmp_path)['status'] == 'reused'
    assert not path.exists()


@pytest.mark.parametrize('name', ['2026-12-21.json', '2026-12-21.summary.json'])
def test_tampering_never_overwrites_evidence(tmp_path, monkeypatch, name):
    monkeypatch.setattr(cli, '_compute', lambda *args: report())
    run(tmp_path)
    target = tmp_path / name
    altered = target.read_bytes().replace(b'"tested": 8', b'"tested": 9')
    target.write_bytes(altered)
    with pytest.raises(ValueError):
        run(tmp_path)
    assert target.read_bytes() == altered


def test_no_query_on_incomplete_week_or_closed_week(tmp_path, monkeypatch):
    monkeypatch.setattr(cli, '_compute', lambda *args: pytest.fail('No source read expected'))
    with pytest.raises(ValueError):
        run(tmp_path, now=READY - timedelta(seconds=1))
    with pytest.raises(ValueError):
        run(tmp_path, week_start=WEEK - timedelta(days=1))
    monkeypatch.setattr(cli, 'session_dates', lambda _: [])
    assert run(tmp_path)['status'] == 'closed'
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    'inject',
    [
        lambda summary: summary.update(symbol='005930'),
        lambda summary: summary['results'][0].update(plan_name='private'),
        lambda summary: summary['results'][0].update(features=['private']),
        lambda summary: summary.update(forward=[{'market': 'KOSPI', 'horizon': 1, 'status': 'hold', 'orders': []}]),
    ],
)
def test_advisory_export_rejects_raw_data(tmp_path, monkeypatch, inject):
    doc = report()
    inject(doc['summary'])
    monkeypatch.setattr(cli, '_compute', lambda *args: doc)
    with pytest.raises(ValueError):
        run(tmp_path)
    assert not list(tmp_path.glob('*.json'))


def test_orphan_summary_does_not_publish_a_new_report_or_rerun(tmp_path, monkeypatch):
    orphan = tmp_path / '2026-12-21.summary.json'
    orphan.write_text('{}')
    monkeypatch.setattr(cli, '_compute', lambda *args: pytest.fail('no recomputation'))
    with pytest.raises(ValueError):
        run(tmp_path)
    assert orphan.read_text() == '{}' and not (tmp_path / '2026-12-21.json').exists()


def test_cli_hides_database_exception_details(tmp_path, monkeypatch, capsys):
    import sys

    def fail(*args):
        raise RuntimeError('private details')

    monkeypatch.setattr(cli, '_compute', fail)
    monkeypatch.setattr(
        sys,
        'argv',
        ['review', '--week-start', '2025-01-06', '--output-dir', str(tmp_path)],
    )
    with pytest.raises(SystemExit) as result:
        cli.main()
    captured = capsys.readouterr()
    assert result.value.code == 1 and not captured.out
    assert 'RuntimeError' in captured.err and 'private' not in captured.err


@pytest.mark.parametrize('stamp', ['2026-12-21T09:00:00+09:00', '2026-12-24T12:00:00+09:00'])
def test_backfilled_research_never_qualifies_for_forward_review(tmp_path, monkeypatch, stamp):
    prior = dict(report(), week_start='2026-12-14', sealed_at_kst=stamp)
    cli.save_artifact(prior, tmp_path / '2026-12-14.json')

    def compute(week, through, previous_review):
        assert previous_review is None
        return report()

    monkeypatch.setattr(cli, '_compute', compute)
    assert run(tmp_path)['status'] == 'created'
    assert json.loads((tmp_path / '2026-12-21.json').read_bytes())['prior_evidence'] == 'late'


@pytest.mark.parametrize(
    'stamp',
    ['2026-12-18T09:00:00+09:00', '2026-12-19T12:00:00', '2026-12-29T12:00:00+09:00'],
)
def test_invalid_prior_seal_does_not_publish_a_new_week(tmp_path, monkeypatch, stamp):
    prior = dict(report(), week_start='2026-12-14', sealed_at_kst=stamp)
    cli.save_artifact(prior, tmp_path / '2026-12-14.json')
    monkeypatch.setattr(cli, '_compute', lambda *args: report())
    with pytest.raises(ValueError):
        run(tmp_path)
    assert not (tmp_path / '2026-12-21.json').exists()


def test_partial_market_report_never_locks_out_complete_retry(tmp_path, monkeypatch):
    from app.analytics import numeric_panel, weekly_numeric

    doc = report()
    doc['summary']['results'][0]['weeks'] = 3
    monkeypatch.setattr(numeric_panel, 'load_numeric_panel', lambda *args, **kwargs: None)
    monkeypatch.setattr(weekly_numeric, 'build_numeric_review', lambda *args, **kwargs: doc)
    out = tmp_path / 'exports'
    assert run(out)['status'] == 'insufficient'
    assert not (out / '2026-12-21.json').exists()
    assert not (out / '2026-12-21.summary.json').exists()


def test_agent_only_receives_numeric_coefficients_for_the_selected_features(tmp_path, monkeypatch):
    doc = report()
    doc['summary']['results'][0]['coefficients'] = {'r5': 'invalid'}
    monkeypatch.setattr(cli, '_compute', lambda *args: doc)
    with pytest.raises(ValueError):
        run(tmp_path / 'exports')


def test_v2_binds_exec_costs_and_only_publishes_paper_aggregates(tmp_path, monkeypatch):
    from app.analytics import weekly_numeric
    from app.analytics.numeric_costs import REFERENCE

    output = tmp_path / 'numeric-v2'
    artifact = tmp_path / 'slippage' / f'{WEEK}.slippage.json'
    artifact.parent.mkdir()
    artifact.write_text('{"masked":true}')
    artifact.chmod(0o600)
    calls = []

    def compute(panel, **kwargs):
        calls.append(kwargs)
        body = report()
        body['schema_version'] = 'krx_numeric_review_v2'
        body['protocol'] = {
            'forward_costs': REFERENCE.describe(),
            'live_promotion': False,
        }
        for row in body['summary']['results']:
            row.update(weeks=26, mean_ex_best_symbol_pp=-0.1)
        body['summary']['results'].append(dict(body['summary']['results'][0], market='KOSDAQ'))
        return body

    monkeypatch.setattr(cli, '_load_panel', lambda through: object())
    monkeypatch.setattr(weekly_numeric, 'build_numeric_review_v2', compute)
    options = {'v2': True, 'watch_root': tmp_path / 'watch', 'trial_pin': 'c' * 64}
    assert run(output, **options)['status'] == 'created'
    brief = json.loads((output / f'{WEEK}.summary.json').read_bytes())
    assert brief['schema_version'] == 'krx_numeric_summary_v2'
    assert brief['summary']['decider_shadow']['status'] == 'missing_prior'
    assert brief['summary']['decider_shadow']['promotion_allowed'] is False
    assert brief['summary']['paper_costs'] == REFERENCE.describe()
    assert 'private_rows' not in brief and 'masked' not in json.dumps(brief)
    assert calls[0]['slippage'] == {'masked': True}
    artifact.unlink()
    assert run(output, **options)['status'] == 'reused'
    assert len(calls) == 1
    with pytest.raises(ValueError):
        run(output)

    for key in ('decider_shadow', 'paper_costs'):
        bad = dict(
            report(),
            schema_version='krx_numeric_review_v2',
            summary=json.loads(json.dumps(brief['summary'])),
        )
        bad['summary'][key]['symbol'] = 'private'
        with pytest.raises(ValueError):
            cli._validate(bad, str(WEEK), v2=True)
