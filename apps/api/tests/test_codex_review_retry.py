import json
import runpy
from datetime import UTC
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
SHA = 'a' * 40
BOT = {'login': 'chatgpt-codex-connector[bot]', 'id': 199175422, 'type': 'Bot'}
PR: dict[str, Any] = {'state': 'open', 'draft': False, 'head': {'sha': SHA, 'repo': {'full_name': 'owner/repo'}}}


def comment(number, body):
    return {'id': number, 'user': BOT, 'performed_via_github_app': {'id': 1144995}, 'body': body}


def summary(status, sha=SHA):
    record = {'code_review': {'commit_sha': sha, 'status': status}}
    return comment(
        1,
        '<!-- codex-pull-request-review-summary -->\n<!-- codex-review-state:v1 '
        + json.dumps(record)
        + ' -->\n',
    )


ERROR = comment(
    2,
    'Codex Review: Something went wrong. Try again later by commenting “@codex review”.'
    '\n\n```\nAn unknown error occurred\n```\n',
)


def test_retry_current_head_once_after_confirmed_unknown_error():
    retry = runpy.run_path(str(ROOT / 'scripts/codex_review_retry.py'))['retry']
    records = [{'id': 0, 'user': None, 'body': 'archived'}, summary('failed'), ERROR]
    sent = []

    def post(body):
        sent.append(body)
        records.append({'id': 3, 'user': {'login': 'github-actions[bot]'}, 'body': body})
        records[1] = summary('running')

    assert retry('owner/repo', ERROR, lambda: PR, lambda: records, post, lambda _: None) == 'acknowledged'
    assert len(sent) == 1 and sent[0].splitlines()[0] == '@codex review'
    records.extend([comment(4, ERROR['body'])])
    records[1] = summary('failed')
    assert retry('owner/repo', records[-1], lambda: PR, lambda: records, post, lambda _: None) == 'skipped'
    assert len(sent) == 1


def test_no_retry_for_unverified_failed_or_superseded_evidence():
    retry = runpy.run_path(str(ROOT / 'scripts/codex_review_retry.py'))['retry']

    def forbidden(*args):
        raise AssertionError('unexpected write or wait')

    for rows in (
        [summary('completed'), ERROR],
        [summary('running'), ERROR],
        [summary('failed'), summary('failed'), ERROR],
        [summary('failed', ''), ERROR],
        [ERROR],
        [summary('failed'), {**ERROR, 'user': {'id': 42, 'login': BOT['login']}}],
        [summary('failed'), {**ERROR, 'performed_via_github_app': None}],
        [summary('failed'), {**ERROR, 'body': 'Codex Review: Something went wrong. Rate limit exceeded.'}],
        [summary('failed'), ERROR, {'id': 3, 'user': {'login': 'owner'}, 'body': '@codex review'}],
        [summary('failed'), ERROR, comment(4, 'New reply')],
    ):
        assert (
            retry('owner/repo', ERROR, lambda: PR, lambda rows=rows: rows, forbidden, forbidden) == 'skipped'
        )
    for patch in (
        {'draft': True},
        {'state': 'closed'},
        {'head': {'sha': SHA, 'repo': {'full_name': 'other/fork'}}},
    ):
        assert (
            retry(
                'owner/repo',
                ERROR,
                lambda patch=patch: {**PR, **patch},
                lambda: [summary('failed'), ERROR],
                forbidden,
                forbidden,
            )
            == 'skipped'
        )


def test_missing_acknowledgement_is_not_silently_accepted():
    import pytest

    retry = runpy.run_path(str(ROOT / 'scripts/codex_review_retry.py'))['retry']
    requests: list[str] = []
    delays: list[int] = []
    with pytest.raises(RuntimeError, match='No Codex acknowledgement'):
        retry(
            'owner/repo',
            ERROR,
            lambda: PR,
            lambda: [summary('failed'), ERROR],
            requests.append,
            delays.append,
        )
    assert len(requests) == 1
    assert sum(delays) == 180


def test_slow_connector_may_complete_without_a_visible_running_state():
    retry = runpy.run_path(str(ROOT / 'scripts/codex_review_retry.py'))['retry']
    rows = [summary('failed'), ERROR]
    delays: list[int] = []

    def wait(seconds):
        delays.append(seconds)
        if sum(delays) >= 135:
            rows[0] = summary('completed')

    assert retry('owner/repo', ERROR, lambda: PR, lambda: rows, lambda _: None, wait) == 'acknowledged'


def test_connector_completion_for_the_previous_head_is_not_a_success():
    import pytest

    retry = runpy.run_path(str(ROOT / 'scripts/codex_review_retry.py'))['retry']
    rows = [summary('failed', 'b' * 40), ERROR]
    with pytest.raises(RuntimeError, match='No Codex acknowledgement'):
        retry(
            'owner/repo',
            ERROR,
            lambda: PR,
            lambda: rows,
            lambda _: rows.__setitem__(0, summary('completed', 'b' * 40)),
            lambda _: None,
        )


def test_old_event_cannot_trigger_review_on_an_unrelated_revision():
    from datetime import datetime

    recent = runpy.run_path(str(ROOT / 'scripts/codex_review_retry.py'))['recent']
    event = {'created_at': '2026-12-29T02:17:09Z'}
    assert recent(event, datetime(2026, 12, 29, 2, 18, tzinfo=UTC))
    assert not recent(event, datetime(2026, 12, 29, 4, 19, tzinfo=UTC))


def test_no_acknowledgement_after_the_head_changes():
    import pytest

    retry = runpy.run_path(str(ROOT / 'scripts/codex_review_retry.py'))['retry']
    rows = [summary('failed'), ERROR]
    pulls = iter([PR, {**PR, 'head': {**PR['head'], 'sha': 'b' * 40}}])
    with pytest.raises(RuntimeError, match='head changed'):
        retry(
            'owner/repo',
            ERROR,
            lambda: next(pulls),
            lambda: rows,
            lambda _: rows.__setitem__(0, summary('running')),
            lambda _: None,
        )


def test_retry_runs_only_default_branch_code_for_connector_errors():
    from tests.test_agent_loop_workflows import load

    workflow = load(ROOT / '.github/workflows/codex-review-retry.yml')
    assert workflow['on'] == {'issue_comment': {'types': ['created']}}
    job = workflow['jobs']['retry']
    assert job['runs-on'] == 'ubuntu-latest' and '199175422' in job['if']
    assert job['steps'][0]['with']['ref'] == '${{ github.sha }}'
    assert job['steps'][0]['with']['persist-credentials'] is False
    assert workflow['permissions'] == {'contents': 'read', 'pull-requests': 'write'}
