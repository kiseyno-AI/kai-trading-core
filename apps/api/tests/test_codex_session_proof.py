import json
import sqlite3
from contextlib import closing
from uuid import uuid4

import pytest

from app.agent_cli.session_proof import observe

MODEL = 'gpt-6.1-sol'
ANSWER = '{"ok":true}'


def _lines(items):
    return b''.join(json.dumps(item).encode() + b'\n' for item in items)


def _fixture(home):
    thread = str(uuid4())
    turn = str(uuid4())
    session = str(uuid4())
    rollout = home / 'sessions' / '2026' / '12' / '15' / f'rollout-date-{thread}.jsonl'
    rollout.parent.mkdir(parents=True)
    ids = {'turn_id': turn, 'root_turn_id': turn}
    usage = {'input_tokens': 15, 'output_tokens': 3, 'cached_input_tokens': 2}
    events = [
        {'type': 'thread.started', 'thread_id': thread}, {'type': 'turn.started'},
        {'type': 'item.completed', 'item': {'type': 'agent_message', 'text': ANSWER}},
        {'type': 'turn.completed', 'usage': usage},
    ]
    rows = [
        {'type': 'session_meta', 'payload': {'id': thread, 'session_id': session, 'model_provider': 'openai'}},
        {'type': 'event_msg', 'payload': dict(type='task_started', **ids)},
        {'type': 'turn_context', 'payload': dict(model=MODEL, effort='max', **ids)},
        {'type': 'token_usage_record', 'payload': dict(
            thread_id=thread, session_id=session, response_id='resp_fixture', model=MODEL,
            thread_token_usage=dict(**usage, total_tokens=18), **ids)},
        {'type': 'event_msg', 'payload': dict(type='task_complete', last_agent_message=ANSWER, **ids)},
    ]
    registry = home / 'state_5.sqlite'
    with closing(sqlite3.connect(registry)) as db:
        db.execute('CREATE TABLE threads (id, model_provider, model, tokens_used, rollout_path)')
        db.execute('INSERT INTO threads VALUES (?,?,?,?,?)', (thread, 'openai', MODEL, 18, str(rollout)))
        db.commit()
    rollout.write_bytes(_lines(rows))
    return events, rows, registry, rollout


def test_binding_observes_a_single_finished_session_without_copying_payloads(tmp_path):
    events, _, registry, rollout = _fixture(tmp_path)
    result = observe(tmp_path, _lines(events), (ANSWER + '\n').encode(), 'openai/' + MODEL, 'max')
    assert set(result) == {'provider', 'model', 'fingerprint'}
    assert (result['provider'], result['model']) == ('openai', MODEL)
    assert all(type(n) is int for n in result['fingerprint'].values())
    assert {registry.stat().st_size, rollout.stat().st_size} <= set(result['fingerprint'].values())


@pytest.mark.parametrize('mutation', [
    'registry_model', 'registry_provider', 'registry_thread', 'registry_tokens', 'registry_duplicate',
    'registry_link', 'rollout_link', 'parent_link', 'escape',
    'thread', 'multiple_turns', 'tool', 'answer', 'stdout_text', 'incomplete',
    'session', 'turn', 'turn_model', 'usage_model', 'usage_session', 'usage_tokens',
    'usage_missing', 'rollout_text', 'rollout_incomplete', 'reroute', 'second_completion',
])
def test_session_proof_rejects_ambiguous_or_untrusted_data(tmp_path, mutation):
    home = tmp_path / 'home'
    events, rows, registry, rollout = _fixture(home)
    answer = ANSWER
    with closing(sqlite3.connect(registry)) as db:
        if mutation.startswith('registry_') and mutation != 'registry_link':
            db.execute({
                'registry_model': "UPDATE threads SET model='other'",
                'registry_provider': "UPDATE threads SET model_provider='other'",
                'registry_thread': "UPDATE threads SET id='unrelated'",
                'registry_tokens': 'UPDATE threads SET tokens_used=0',
                'registry_duplicate': 'INSERT INTO threads SELECT * FROM threads',
            }[mutation])
        elif mutation == 'escape':
            outside = tmp_path / rollout.name
            db.execute('UPDATE threads SET rollout_path=?', (str(outside),))
            rollout = outside
        db.commit()
    if mutation == 'thread':
        events[0]['thread_id'] = str(uuid4())
    elif mutation == 'multiple_turns':
        events.extend(events[1:])
    elif mutation == 'tool':
        events.insert(2, {'type': 'item.started', 'item': {'type': 'command_execution'}})
    elif mutation == 'answer':
        answer = 'private mismatch'
    elif mutation == 'stdout_text':
        events[2]['item']['text'] = 'private mismatch'
    elif mutation == 'incomplete':
        events.pop()
    elif mutation == 'session':
        rows[0]['payload']['id'] = str(uuid4())
    elif mutation == 'turn':
        rows[-1]['payload']['turn_id'] = str(uuid4())
    elif mutation == 'turn_model':
        rows[2]['payload']['model'] = 'other'
    elif mutation == 'usage_model':
        rows[3]['payload']['model'] = 'other'
    elif mutation == 'usage_session':
        rows[3]['payload']['session_id'] = str(uuid4())
    elif mutation == 'usage_tokens':
        rows[3]['payload']['thread_token_usage']['total_tokens'] += 1
    elif mutation == 'usage_missing':
        rows.pop(3)
    elif mutation == 'rollout_text':
        rows[-1]['payload']['last_agent_message'] = 'private mismatch'
    elif mutation == 'rollout_incomplete':
        rows.pop()
    elif mutation == 'reroute':
        rows.insert(2, {'type': 'event_msg', 'payload': {'type': 'model_reroute'}})
    elif mutation == 'second_completion':
        rows.append(rows[-1])
    rollout.write_bytes(_lines(rows))
    if mutation in ('registry_link', 'rollout_link', 'parent_link'):
        path = {'registry_link': registry, 'rollout_link': rollout, 'parent_link': rollout.parent}[mutation]
        target = path.rename(path.with_suffix('.target'))
        path.symlink_to(target)
    with pytest.raises(ValueError) as rejected:
        observe(home, _lines(events), answer.encode(), MODEL, 'max')
    assert 'private mismatch' not in str(rejected.value)


@pytest.mark.parametrize('file_index', [2, 3])
def test_reject_group_writable_evidence(tmp_path, file_index):
    fixture = _fixture(tmp_path)
    fixture[file_index].chmod(0o660)
    with pytest.raises(ValueError):
        observe(tmp_path, _lines(fixture[0]), ANSWER.encode(), MODEL, 'max')


def test_completed_session_uses_committed_wal_evidence_even_before_checkpoint(tmp_path):
    events, _, registry, _ = _fixture(tmp_path)
    with closing(sqlite3.connect(registry)) as db:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('PRAGMA wal_autocheckpoint=0')
        db.execute("UPDATE threads SET model='different'")
        db.commit()
        # A stale base file still names the requested model. Reject the newer mismatch.
        with pytest.raises(ValueError, match='Unverified'):
            observe(tmp_path, _lines(events), ANSWER.encode(), 'openai/' + MODEL, 'max')
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        db.execute('UPDATE threads SET model=?', (MODEL,))
        db.commit()
        result = observe(tmp_path, _lines(events), ANSWER.encode(), 'openai/' + MODEL, 'max')
        assert result['model'] == MODEL


@pytest.mark.parametrize('suffix', ['-wal', '-shm', '-journal'])
def test_rejects_linked_registry_sidecars(tmp_path, suffix):
    events, _, registry, _ = _fixture(tmp_path)
    registry.with_name(registry.name + suffix).symlink_to(tmp_path / 'unrelated')
    with pytest.raises(ValueError, match='Unverified'):
        observe(tmp_path, _lines(events), ANSWER.encode(), 'openai/' + MODEL, 'max')


@pytest.mark.parametrize('actual', [None, 'low', 'ultra', ''])
def test_completed_session_must_confirm_the_requested_effort(tmp_path, actual):
    events, rows, _, rollout = _fixture(tmp_path)
    if actual is None:
        del rows[2]['payload']['effort']
    else:
        rows[2]['payload']['effort'] = actual
    rollout.write_bytes(_lines(rows))
    with pytest.raises(ValueError, match='Unverified'):
        observe(tmp_path, _lines(events), ANSWER.encode(), 'openai/' + MODEL, 'max')
