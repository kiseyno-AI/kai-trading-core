"""One fresh, non-interactive Codex session per observation."""

from __future__ import annotations

import json
import math
import os
import re
from pathlib import Path
import signal
import subprocess
import tempfile


ANALYST_MODEL = 'openai/gpt-6.3-astra'


def strict_json(raw: str | bytes) -> dict:
    def unique(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError('duplicate JSON key')
        return obj

    def finite(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError('non-finite number')
        return number

    result = json.loads(raw, object_pairs_hook=unique, parse_constant=finite, parse_float=finite)
    if not isinstance(result, dict):
        raise ValueError('expected a JSON object')
    return result


class AgentError(RuntimeError):
    """Only fixed, non-sensitive codes reach the operator log."""


class InvalidOutput(AgentError):
    """Distinguish a rejected answer from a broken CLI without storing its content."""

    def __init__(self, reason: str) -> None:
        super().__init__('codex_invalid_output')
        self.reason = reason


def _turn_usage(stdout: bytes) -> dict:
    """Accept only informational CLI events and exactly one terminal completion."""
    usage = None
    starts = set()
    for line in stdout.splitlines():
        event = strict_json(line)
        kind = event.get('type')
        if usage is not None:
            raise InvalidOutput('event_stream')
        if kind in ('error', 'turn.failed'):
            raise AgentError('codex_turn_failed')
        if kind in ('thread.started', 'turn.started'):
            if kind in starts or 'turn.started' in starts:
                raise InvalidOutput('event_stream')
            starts.add(kind)
        elif kind in ('item.started', 'item.updated', 'item.completed'):
            item = event.get('item')
            if not isinstance(item, dict) or not isinstance(item.get('type'), str):
                raise InvalidOutput('event_stream')
            if item['type'] not in ('reasoning', 'agent_message'):
                raise AgentError('codex_unexpected_item')
        elif kind == 'turn.completed':
            data = event.get('usage', {})
            if not isinstance(data, dict):
                raise InvalidOutput('event_stream')
            usage = {k: data[k] for k in ('input_tokens', 'cached_input_tokens', 'output_tokens') if k in data}
            if any(type(n) is not int or n < 0 for n in usage.values()):
                raise InvalidOutput('event_stream')
        else:
            raise InvalidOutput('event_stream')
    if usage is None:
        raise InvalidOutput('event_stream')
    return usage


def output_schema(role: str) -> dict | None:
    """Constrain symbol replies only. Market summaries have a different envelope."""
    if role not in ('technical-summarizer', 'eod-summarizer'):
        return None

    def obj(**fields):
        return dict(type='object', properties=fields, required=list(fields), additionalProperties=False)

    def array(field):
        return dict(type='array', items=field)

    text = {'type': 'string'}
    number = {'type': 'number'}
    if role == 'eod-summarizer':
        view = obj(data_grade={'type': 'string', 'enum': ['A', 'B', 'C', 'D']},
                   blocking_gaps=array(text), confidence_gaps=array(text),
                   not_applicable=array(text), relevance_note=text)
        details = obj(evidence=text, evidence_ledger=array(text), market_context=text,
                      smallest_checks=array(text), house_view=view)
    else:
        scenario = obj(name=text, probability_pct=number, target=text, invalidation=text, supporting_facts=array(text))
        view = obj(trend_state=text, direction={'type': 'string', 'enum': ['up', 'down', 'neutral']},
                   horizon_sessions={'type': ['integer', 'null']}, bull_case=text, bear_case=text,
                   invalidation=text, key_levels=obj(support=array(number), resistance=array(number), basis=text),
                   reward_risk=text, extension={'type': ['string', 'null'], 'enum': ['none', 'mild', 'high', None]},
                   scenarios=array(scenario))
        details = obj(evidence=text, house_view=view)
    feedback = obj(role={'type': 'string', 'enum': [role]}, symbol=text, market_date=text, summary=text,
                   confidence=number, risk_flags=array(text), details=details,
                   improvement_notes=array(text))
    return obj(items=array(obj(symbol=text, feedback=feedback)))


def execute(prompt: str, *, binary: str = 'codex', timeout: int = 180, effort: str = 'low',
            schema: dict | None = None) -> tuple[dict, dict]:
    output, usage, _ = _execute(prompt, binary, timeout, effort, schema, expected_model=None)
    return output, usage


def execute_observed(prompt: str, *, expected_model: str, binary: str = 'codex', timeout: int = 180,
                     effort: str = 'low', schema: dict | None = None) -> tuple[dict, dict, dict]:
    """Request one named model and verify its completed local session before cleanup."""
    if not re.fullmatch(r'openai/[A-Za-z0-9][A-Za-z0-9._-]*', expected_model):
        raise AgentError('codex_expected_model_invalid')
    if binary != 'codex' and not Path(binary).is_absolute():
        raise AgentError('codex_start_failed')
    output, usage, proof = _execute(prompt, binary, timeout, effort, schema, expected_model)
    if not proof:
        raise AgentError('codex_model_unverified')
    return output, usage, proof


def _execute(prompt: str, binary: str, timeout: int, effort: str, schema: dict | None,
             expected_model: str | None) -> tuple[dict, dict, dict | None]:
    auth = Path(os.environ.get('CODEX_HOME') or Path.home() / '.codex') / 'auth.json'
    if not auth.is_file():
        raise AgentError('codex_file_login_required')
    with tempfile.TemporaryDirectory(prefix='kai-agent-') as directory:
        root = Path(directory)
        home, work, answer = root / 'state', root / 'task', root / 'answer'
        home.mkdir(mode=0o700)
        work.mkdir(mode=0o700)
        (home / 'auth.json').symlink_to(auth.absolute())
        args = [
            binary, 'exec', '--json', '--ignore-user-config',
            '--skip-git-repo-check', '--sandbox', 'read-only',
            '-c', 'approval_policy="never"', '-c', 'web_search="disabled"',
            '-c', 'project_doc_max_bytes=0', '-c', f'model_reasoning_effort="{effort}"',
        ]
        if expected_model is None:
            args.append('--ephemeral')
        else:
            # Keep session evidence only inside this private, single-call home.
            args.extend(['--model', expected_model.split('/')[1], '-c', 'model_provider="openai"'])
        for feature in ('apps', 'computer_use', 'hooks', 'memories', 'multi_agent', 'plugins',
                        'shell_tool', 'shell_snapshot', 'unified_exec'):
            args.extend(['--disable', feature])
        if schema is not None:
            schema_file = root / 'output-schema.json'
            schema_file.write_text(json.dumps(schema, allow_nan=False), encoding='utf-8')
            args.extend(['--output-schema', str(schema_file)])
        args.extend(['--output-last-message', str(answer), '-'])
        env = {'PATH': os.defpath + ':/opt/homebrew/bin:/usr/local/bin', 'HOME': str(root),
               'CODEX_HOME': str(home), 'LANG': 'en_US.UTF-8', 'TMPDIR': str(root)}
        try:
            process = subprocess.Popen(
                args, env=env, cwd=work, start_new_session=True,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
        except OSError:
            raise AgentError('codex_start_failed') from None
        try:
            stdout, stderr = process.communicate(prompt.encode(), timeout=timeout)
        except BaseException as exc:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            if isinstance(exc, subprocess.TimeoutExpired):
                raise AgentError('codex_timeout') from None
            raise
        if process.returncode:
            diagnostic = (stderr + stdout).lower()
            if any(k in diagnostic for k in (b'rate limit', b'usage limit', b'quota exceeded', b'too many requests')):
                raise AgentError('codex_rate_limited')
            if any(k in diagnostic for k in (b'unauthorized', b'not logged in', b'authentication failed', b'token expired')):
                raise AgentError('codex_login_required')
            raise AgentError('codex_process_failed')
        try:
            usage = _turn_usage(stdout)
        except (ValueError, TypeError, AttributeError, RecursionError):
            raise InvalidOutput('event_stream') from None
        try:
            if answer.is_symlink() or not answer.is_file():
                raise InvalidOutput('answer_missing')
            if answer.stat().st_size > 256_000:
                raise InvalidOutput('answer_oversize')
            raw = answer.read_bytes()
        except OSError:
            raise InvalidOutput('answer_io') from None
        if not raw.strip():
            raise InvalidOutput('answer_empty')
        try:
            output = strict_json(raw)
        except (ValueError, TypeError, RecursionError):
            raise InvalidOutput('answer_json') from None

        observation = None
        if expected_model is not None:
            from app.agent_cli.session_proof import observe

            try:
                observation = observe(home, stdout, raw, expected_model, effort)
            except (ValueError, OSError):
                raise AgentError('codex_model_unverified') from None
        return output, usage, observation
