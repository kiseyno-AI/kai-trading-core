"""Bind one completed Codex CLI turn to its isolated local session registry."""

import os
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import UUID

from app.agent_context.safe_file import (
    SafeFileReadError,
    fingerprint_regular_file,
    read_bounded_regular_file,
)


def _trusted(path):
    info = fingerprint_regular_file(path)
    if info['uid'] != os.getuid() or info['mode'] & 0o022 or path.lstat().st_nlink != 1:
        raise ValueError
    return info


def _registry(home, thread, expected):
    root = home.resolve(strict=True)
    path = root / 'state_5.sqlite'
    info = _trusted(path)
    # A clean CLI exit can leave the latest committed turn in the WAL.
    # immutable=1 ignores it and can accept obsolete model evidence.
    for suffix in ('-wal', '-shm', '-journal'):
        sidecar = path.with_name(path.name + suffix)
        if os.path.lexists(sidecar):
            _trusted(sidecar)
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        [(key, provider, model, tokens, location)] = db.execute(
            'SELECT id, model_provider, model, tokens_used, rollout_path FROM threads LIMIT 2')
    if (info != _trusted(path) or key != thread or provider != 'openai'
            or not model or model != expected.removeprefix('openai/') or type(tokens) is not int or tokens <= 0):
        raise ValueError
    rollout = Path(location)
    # macOS may canonicalize the temporary parent from /var to /private/var.
    sessions = root / 'sessions'
    if rollout.is_relative_to(home):
        rollout = sessions / rollout.relative_to(home / 'sessions')
    if (not rollout.is_relative_to(sessions) or rollout.resolve(strict=True) != rollout
            or not rollout.name.endswith(f'-{thread}.jsonl')):
        raise ValueError
    return provider, model, tokens, info, rollout


def observe(home: Path, stdout: bytes, answer: bytes, expected_model: str, expected_effort: str) -> dict:
    """Verify the isolated post-exit files before the caller removes the temporary home."""
    from app.agent_cli.runner import strict_json

    try:
        if home.is_symlink() or not home.is_absolute():
            raise ValueError
        started, turn, *items, done = [strict_json(line) for line in stdout.splitlines()]
        thread = started['thread_id']
        if (started['type'] != 'thread.started' or str(UUID(thread)) != thread
                or turn['type'] != 'turn.started' or done['type'] != 'turn.completed'):
            raise ValueError
        last = None
        for event in items:
            item = event['item']
            if (event['type'] not in ('item.started', 'item.updated', 'item.completed')
                    or item['type'] not in ('agent_message', 'reasoning')):
                raise ValueError
            if event['type'] == 'item.completed' and item['type'] == 'agent_message':
                last = item['text']
        if not last or last.strip() != answer.decode().strip():
            raise ValueError
        provider, model, tokens, fingerprint, path = _registry(home, thread, expected_model)
        _trusted(path)
        rollout = read_bounded_regular_file(path, max_bytes=32_000_000)
        sequence = []
        for line in rollout.content.splitlines():
            record = strict_json(line)
            key, payload = record['type'], record['payload']
            if key == 'event_msg':
                key = payload['type']
            if key in ('model_reroute', 'model_rerouted', 'turn_aborted', 'error'):
                raise ValueError
            if key in ('session_meta', 'task_started', 'turn_context', 'token_usage_record', 'task_complete'):
                sequence.append((key, payload))
        if [k for k, _ in sequence] != [
                'session_meta', 'task_started', 'turn_context', 'token_usage_record', 'task_complete']:
            raise ValueError
        meta, start, context, usage, complete = (payload for _, payload in sequence)
        totals = usage['thread_token_usage']
        if (meta['id'] != thread or meta['model_provider'] != provider or usage['thread_id'] != thread
                or not meta['session_id'] or usage['session_id'] != meta['session_id']
                or context['model'] != model or usage['model'] != model or not usage['response_id']
                or not expected_effort or context['effort'] != expected_effort
                or not start['turn_id'] or not start['root_turn_id']
                or any(record[key] != start[key] for record in (context, usage, complete)
                       for key in ('turn_id', 'root_turn_id'))
                or totals['total_tokens'] != tokens
                or any(totals[k] != done['usage'][k] for k in ('input_tokens', 'output_tokens'))
                or complete['last_agent_message'].strip() != last.strip()):
            raise ValueError
        fingerprint.update(rollout_size=rollout.fingerprint['size'], rollout_mtime_ns=rollout.fingerprint['mtime_ns'])
        return {'provider': provider, 'model': model, 'fingerprint': fingerprint}
    except (OSError, sqlite3.Error, SafeFileReadError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        raise ValueError('Unverified Codex CLI session') from None
