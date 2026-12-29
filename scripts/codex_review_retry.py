"""Retry one connector failure per PR revision. Runs from the trusted default branch."""

import json
import os
import re
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

SUMMARY = '<!-- codex-pull-request-review-summary -->\n<!-- codex-review-state:v1 '
FAILURE = 'Codex Review: Something went wrong.'
REQUEST = '@codex review'


def recent(event, now):
    created = datetime.fromisoformat(event['created_at'])
    return 0 <= (now - created).total_seconds() <= 600


def connector(row):
    user = row.get('user') or {}
    return (
        user.get('id') == 199175422
        and user.get('login') == 'chatgpt-codex-connector[bot]'
        and (row.get('performed_via_github_app') or {}).get('id') == 1144995
    )


def review_state(comments):
    bodies = [r['body'] for r in comments if connector(r) and r['body'].startswith(SUMMARY)]
    if len(bodies) != 1:
        return {}
    data = json.loads(bodies[0][len(SUMMARY) :].split(' -->', 1)[0])
    return data.get('code_review') or {}


def eligible_head(repo, pr):
    if pr.get('state') == 'open' and pr.get('draft') is False:
        head = pr['head']
        if (head.get('repo') or {}).get('full_name') == repo and re.fullmatch('[a-f0-9]{40}', head['sha']):
            return head['sha']
    return None


def retry(repo, event, pull, comments, post, sleep):
    # Re-read the connector reply and its machine state after the webhook settles.
    rows = comments()
    failure = next((r for r in rows if r['id'] == event['id'] and connector(r)), None)
    if (
        not failure
        or not failure['body'].startswith(FAILURE)
        or 'An unknown error occurred' not in failure['body']
    ):
        return 'skipped'
    state = review_state(rows)
    sha = eligible_head(repo, pull())
    if (
        not sha
        or state.get('status') != 'failed'
        or not re.fullmatch('[a-f0-9]{40}', state.get('commit_sha') or '')
    ):
        return 'skipped'
    marker = f'<!-- kai-codex-retry:{sha} -->'
    for row in rows:
        if (row.get('user') or {}).get('login') == 'github-actions[bot]' and marker in row['body']:
            return 'skipped'
        if row['id'] > event['id'] and (connector(row) or row['body'].lstrip().startswith(REQUEST)):
            return 'skipped'
    # A fix may have landed since the failure. Only the current head can be acknowledged.
    post(f'{REQUEST}\n\n{marker}')
    for _ in range(12):
        sleep(15)
        current = review_state(comments())
        if current.get('commit_sha') == sha and current.get('status') in ('running', 'completed'):
            if eligible_head(repo, pull()) != sha:
                raise RuntimeError('PR closed, moved to draft or head changed during review request.')
            return 'acknowledged'
    raise RuntimeError('No Codex acknowledgement for this head. Check the connector before a manual review.')


def main():
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_bytes())
    if not recent(event['comment'], datetime.now(UTC)):
        raise RuntimeError('Stale Codex error. Check the latest revision before requesting a review.')
    repo = os.environ['GITHUB_REPOSITORY']
    number = int(event['issue']['number'])
    base = f'repos/{repo}'
    path = f'{base}/issues/{number}/comments'

    def api(*args):
        return json.loads(subprocess.check_output(['gh', 'api', *args], timeout=25))

    def comments():
        pages = api('--paginate', '--slurp', path + '?per_page=100')
        return [row for page in pages for row in page]

    result = retry(
        repo,
        event['comment'],
        lambda: api(f'{base}/pulls/{number}'),
        comments,
        lambda body: api(path, '-f', 'body=' + body),
        time.sleep,
    )
    print(f'Codex review retry {result}')


if __name__ == '__main__':
    main()
