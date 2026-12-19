from pathlib import Path
import sys

import pytest

from app.agent_cli.runner import AgentError, execute, strict_json


def test_one_off_call_isolated_from_core_and_prior_sessions(tmp_path, monkeypatch):
    homes = []
    auth = tmp_path / 'auth.json'
    auth.write_text('fixture', encoding='utf8')
    monkeypatch.setenv('CODEX_HOME', str(tmp_path))
    monkeypatch.setenv('KIS_APP_SECRET', 'never-inherit')
    monkeypatch.setenv('UPSTREAM_BEARER_TOKEN', 'never-inherit')
    monkeypatch.setenv('OPENAI_API_KEY', 'never-inherit')
    monkeypatch.setenv('CODEX_THREAD_ID', 'never-inherit')
    binary = tmp_path / 'codex'
    binary.write_text("""#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
cli=sys.argv
assert '--ephemeral' in cli and '--ignore-user-config' in cli and 'read-only' in cli
assert 'approval_policy="never"' in cli and 'web_search="disabled"' in cli
assert {'apps', 'computer_use', 'hooks', 'plugins', 'shell_tool', 'unified_exec'} <= {
    cli[i+1] for i, arg in enumerate(cli) if arg == '--disable'
}
assert not any(v == 'never-inherit' for v in os.environ.values())
assert 'sensitive' not in str(cli) and sys.stdin.read() == 'sensitive'
home=Path(os.environ['CODEX_HOME'])
assert not (home/'config.toml').exists() and (home/'auth.json').is_symlink()
assert home != Path.cwd() and not (Path.cwd()/'AGENTS.md').exists()
Path(cli[cli.index('--output-last-message')+1]).write_text(json.dumps({'home':str(home)}))
print(json.dumps({'type':'thread.started','thread_id':'fixture'}))
print(json.dumps({'type':'turn.started'}))
print(json.dumps({'type':'item.completed','item':{'type':'reasoning','text':'fixture'}}))
print(json.dumps({'type':'item.completed','item':{'type':'agent_message','text':'fixture'}}))
print(json.dumps({'type':'turn.completed','usage':{'input_tokens':89,'output_tokens':14,'cached_input_tokens':10}}))
""", encoding='utf8')
    binary.chmod(0o700)
    for _ in range(2):
        result, usage = execute('sensitive', binary=str(binary), timeout=5)
        homes.append(result['home'])
        assert usage['input_tokens'] == 89
        assert not Path(result['home']).exists()
    assert homes[0] != homes[1] and auth.read_text() == 'fixture'


@pytest.mark.parametrize('bad', ['{"a":1,"a":2}', '{"a":{"b":1,"b":2}}', '{"a":NaN}', '{"a":1e999}', '[]', 'bad'])
def test_reject_ambiguous_output(bad):
    with pytest.raises(ValueError):
        strict_json(bad)


@pytest.fixture
def fake_cli(tmp_path, monkeypatch):
    monkeypatch.setenv('CODEX_HOME', str(tmp_path))
    (tmp_path / 'auth.json').write_text('fixture-login')

    def run(events, *, answer='{}', diagnostic='', returncode=0, delay=0, symlink=False):
        binary = tmp_path / 'codex'
        binary.write_text(f"""#!{sys.executable}
import sys, time
from pathlib import Path
time.sleep({delay})
print({diagnostic!r}, file=sys.stderr)
print({events!r})
answer = Path(sys.argv[sys.argv.index('--output-last-message')+1])
if {symlink}:
    target = answer.with_suffix('.json')
    target.write_text({answer!r})
    answer.symlink_to(target)
elif {answer is not None}:
    answer.write_text({answer!r})
sys.exit({returncode})
""")
        binary.chmod(0o700)
        return execute('private prompt', binary=str(binary), timeout=0.2 if delay else 5)

    return run


_DONE = '{"type":"turn.completed","usage":{"input_tokens":1}}'


@pytest.mark.parametrize('events', [
    '', '{"type":"turn.started"}', _DONE + '\n' + _DONE,
    _DONE + '\n{"type":"turn.started"}', '{"type":"unexpected"}\n' + _DONE,
    '{"type":"turn.completed","usage":[]}', '{"type":"turn.completed","usage":{"input_tokens":true}}',
    '{"type":"turn.started","type":"turn.completed"}', '{"type":"item.completed"}\n' + _DONE,
])
def test_malformed_or_incomplete_stream_never_accepts_saved_answer(fake_cli, events):
    with pytest.raises(AgentError, match='^codex_invalid_output$'):
        fake_cli(events)


@pytest.mark.parametrize('kind', [
    'command_execution', 'web_search', 'file_change', 'mcp_tool_call', 'collab_tool_call', 'future_tool',
])
def test_tool_attempt_disqualifies_an_otherwise_completed_turn(fake_cli, kind):
    events = '{"type":"item.started","item":{"type":"' + kind + '","text":"private"}}\n' + _DONE
    with pytest.raises(AgentError, match='^codex_unexpected_item$'):
        fake_cli(events)


@pytest.mark.parametrize(('options', 'code'), [
    ({'diagnostic': 'private', 'returncode': 1}, 'codex_process_failed'),
    ({'diagnostic': 'private 401 Unauthorized', 'returncode': 1}, 'codex_login_required'),
    ({'diagnostic': 'private Usage limit exceeded', 'returncode': 1}, 'codex_rate_limited'),
    ({'events': '{"type":"turn.failed","error":{"message":"private"}}'}, 'codex_turn_failed'),
    ({'events': '{"type":"error","message":"private"}'}, 'codex_turn_failed'),
    ({'answer': '{"a":"private","a":1}'}, 'codex_invalid_output'),
    ({'answer': None}, 'codex_invalid_output'),
    ({'symlink': True}, 'codex_invalid_output'),
    ({'delay': 10}, 'codex_timeout'),
])
def test_errors_report_fixed_codes_without_cli_output(fake_cli, capfd, options, code):
    with pytest.raises(AgentError) as error:
        fake_cli(**{'events': _DONE, **options})
    assert str(error.value) == code
    assert capfd.readouterr() == ('', '')


def test_missing_login_stops_before_process_launch(tmp_path, monkeypatch):
    monkeypatch.setenv('CODEX_HOME', str(tmp_path))
    with pytest.raises(AgentError, match='^codex_file_login_required$'):
        execute('private', binary=str(tmp_path / 'absent'))


def test_reject_oversized_answer_even_if_valid_json(fake_cli):
    with pytest.raises(AgentError, match='^codex_invalid_output$'):
        fake_cli(_DONE, answer='{"text":"' + 'x' * 256_000 + '"}')


@pytest.mark.parametrize(('events', 'answer', 'reason'), [
    (_DONE, 'private malformed content', 'answer_json'),
    (_DONE, '{"x":0,"x":1}', 'answer_json'),
    (_DONE, '', 'answer_empty'),
    (_DONE, None, 'answer_missing'),
    ('private event', '{}', 'event_stream'),
    (_DONE + '\n' + _DONE, '{}', 'event_stream'),
])
def test_output_failure_preserves_only_the_diagnostic_category(fake_cli, events, answer, reason):
    with pytest.raises(AgentError, match='^codex_invalid_output$') as err:
        fake_cli(events, answer=answer)
    assert err.value.reason == reason


@pytest.mark.parametrize(('role', 'field'), [
    ('technical-summarizer', 'scenarios'), ('eod-summarizer', 'data_grade'),
])
def test_symbol_schema_is_given_to_codex_outside_prompt_and_removed_after_turn(tmp_path, monkeypatch, role, field):
    from app.agent_cli.runner import output_schema

    schema = output_schema(role)
    assert schema and output_schema('signal-decider') is None
    monkeypatch.setenv('CODEX_HOME', str(tmp_path))
    (tmp_path / 'auth.json').write_text('fixture')
    binary = tmp_path / 'codex'
    binary.write_text(f"""#!{sys.executable}
import json, sys
from pathlib import Path
schema_path = Path(sys.argv[sys.argv.index('--output-schema') + 1])
schema = json.loads(schema_path.read_text())
def check(field):
    if field.get('type') == 'object':
        assert field['additionalProperties'] is False
        assert set(field['properties']) == set(field['required'])
        for sub in field['properties'].values():
            check(sub)
    if field.get('type') == 'array':
        check(field['items'])
check(schema)
assert {field!r} in json.dumps(schema) and 'private' not in json.dumps(schema)
assert sys.stdin.read() == 'private'
Path(sys.argv[sys.argv.index('--output-last-message') + 1]).write_text(json.dumps(dict(file=str(schema_path))))
print('{{"type":"turn.completed"}}')
""")
    binary.chmod(0o700)
    result, _ = execute('private', binary=str(binary), schema=schema)
    assert not Path(result['file']).exists()


def test_model_pin_does_not_substitute_for_completion_evidence(tmp_path, monkeypatch):
    from app.agent_cli.runner import execute_observed

    monkeypatch.setenv('CODEX_HOME', str(tmp_path))
    (tmp_path / 'auth.json').write_text('fake')
    binary = tmp_path / 'fake-codex'
    binary.write_text(f"""#!{sys.executable}
import sys, os
from pathlib import Path
args = sys.argv
assert '--ephemeral' not in args and args[args.index('--model')+1] == 'sample-model'
assert 'model_provider="openai"' in args and '--ignore-user-config' in args
Path(args[args.index('--output-last-message')+1]).write_text('{{}}')
print({_DONE!r})
""")
    binary.chmod(0o700)
    with pytest.raises(AgentError, match='codex_model_unverified'):
        execute_observed('prompt', binary=str(binary), expected_model='openai/sample-model')
    with pytest.raises(AgentError, match='codex_expected_model_invalid'):
        execute_observed('prompt', binary=str(binary), expected_model='other/model')
