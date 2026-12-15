"""Private, immutable CLI observations. No feedback, execution or planning writes."""

from __future__ import annotations

from datetime import date, datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time
import tomllib

from app.agent_cli.runner import ANALYST_MODEL, AgentError, execute, execute_observed, output_schema, strict_json
from app.agent_context.model_identity import DECIDER_ROLES, expected_decider_model
from app.agent_context.roles import DEFAULT_AGENT_NAMES

ROLE_ROOT = Path(__file__).resolve().parents[4] / 'runtime_contracts' / 'codex'
ROLES = (*DEFAULT_AGENT_NAMES, 'weekly-analyst', 'data-integrity-auditor')
ASTRA_SUMMARIZERS = frozenset({'technical-summarizer', 'fundamental-summarizer'})
OBSERVED_ROLES = DECIDER_ROLES | ASTRA_SUMMARIZERS | {'weekly-analyst', 'data-integrity-auditor'}
STATE = Path.home() / '.local' / 'share' / 'kai-agents'


def observed_runtime(role: str) -> tuple[str, str]:
    # The standalone launcher does not source the running service's .env.
    from app.core.settings import Settings

    if role not in OBSERVED_ROLES:
        raise ValueError('invalid observed role')
    cli_settings = Settings(krx_daily_codex_enabled=True)
    model = expected_decider_model(role, settings_obj=cli_settings) if role in DECIDER_ROLES else ANALYST_MODEL
    if not model:
        raise AgentError('codex_expected_model_invalid')
    return model, cli_settings.krx_codex_decider_binary


def valid_effort(role: str, effort: str) -> bool:
    return (
        effort in ('low', 'medium', 'high')
        or (role in DECIDER_ROLES and effort in ('max', 'ultra'))
        or (role == 'weekly-analyst' and effort == 'ultra')
    )


def profile(role: str) -> tuple[str, dict]:
    if role not in ROLES:
        raise ValueError('unknown role')
    root = ROLE_ROOT / role
    files = ('AGENTS.md', 'MEMORY.md', 'skills/analysis/SKILL.md')
    sources = [root / name for name in files]
    if role in DEFAULT_AGENT_NAMES:
        # Reuse this analyst's complete calibration and output rules across runtimes.
        sources.append(ROLE_ROOT.parent / 'openclaw' / 'v1' / role / 'AGENTS.md')
    instructions = [path.read_text(encoding='utf-8').strip() for path in sources]
    if not all(instructions):
        raise ValueError('empty role instructions')
    text = '\n'.join(instructions)
    config = tomllib.loads((root / 'config.toml').read_text(encoding='utf-8'))
    if (set(config) != {'timeout_seconds', 'reasoning_effort'}
            or type(config['timeout_seconds']) is not int or not 10 <= config['timeout_seconds'] <= 600
            or not valid_effort(role, config['reasoning_effort'])):
        raise ValueError('invalid role configuration')
    schema = output_schema(role)
    if schema is not None:
        config['schema'] = schema
    return text, config


def digest(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def publish(path: Path, record: dict) -> None:
    """An interrupted writer cannot leave a partial success for a retry."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(record, handle, ensure_ascii=False, allow_nan=False, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.link(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def observe(root: Path, role: str, day: date, symbol: str, row: dict, *,
            dry_run: bool, cached_only: bool = False) -> dict:
    from app.agent_cli import contracts

    instructions, config = profile(role)
    if role in contracts.ROLES:
        body = contracts.build_prompt(role, day, symbol, row['context'])

        def validate(answer):
            return contracts.validate_output(role, day, symbol, answer)
    else:
        from app.agent_cli import advisory

        if symbol != 'report':
            raise ValueError('invalid advisory scope')
        body = advisory.build_prompt(role, day, row['context'])

        def validate(answer):
            return advisory.validate_output(role, day, answer)

    prompt = instructions + '\n\n' + body
    identity = {
        'schema': 'kai-shadow-v1', 'role': role, 'market_date': day.isoformat(),
        'symbol': symbol, 'source_id': str(row['source_id']), 'prompt_sha256': digest(prompt),
        'profile_sha256': digest([instructions, config]), 'shadow_only': True,
    }
    model = None
    if role in OBSERVED_ROLES:
        model, binary = observed_runtime(role)
        identity.update(model=model, reasoning_effort=config['reasoning_effort'])
    record = dict(identity, prompt_chars=len(prompt), usage={}, feedback=None, elapsed_ms=None,
                  baseline_metrics=row.get('baseline_metrics', {}))
    if dry_run:
        return dict(record, status='dry_run', cached=False)
    directory = root / role / day.isoformat()
    target = directory / (digest(identity) + '.json')

    def read_cache():
        if not target.exists() and not target.is_symlink():
            return dict(record, status='error', error='cache_miss', cached=False)
        try:
            if target.is_symlink() or not target.is_file() or target.stat().st_size > 1_000_000:
                raise ValueError
            stored = strict_json(target.read_bytes())
            checksum = stored.pop('sha256')
            if (checksum != digest(stored) or stored.get('status') != 'ok'
                    or any(stored.get(k) != v for k, v in identity.items())):
                raise ValueError
            payload = stored['feedback']
            if role in contracts.ROLES:
                payload = {'items': [{'symbol': symbol, 'feedback': payload}]}
            return dict(stored, cached=True, feedback=validate(payload),
                        baseline_metrics=record['baseline_metrics'])
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            raise AgentError('invalid_cached_observation') from None

    if cached_only:
        return read_cache()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with target.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if target.exists() or target.is_symlink():
            return read_cache()
        feedback = None
        start = time.monotonic()
        record['started_at'] = datetime.now(timezone.utc).isoformat()
        try:
            if model is not None:
                output, usage, _ = execute_observed(
                    prompt, expected_model=model, binary=binary,
                    timeout=config['timeout_seconds'], effort=config['reasoning_effort'], schema=config.get('schema'),
                )
            else:
                output, usage = execute(prompt, timeout=config['timeout_seconds'], effort=config['reasoning_effort'],
                                        schema=config.get('schema'))
            record.update(usage=usage)
            feedback = validate(output)
        except (AgentError, ValueError) as exc:
            code = str(exc) if isinstance(exc, AgentError) else 'invalid_contract'
            record.update(status='error', error=code)
            target = directory / f'{digest(identity)}-{time.time_ns()}.error.json'
        else:
            # Retain the validated original for revalidation. Compare normalized fields on both paths.
            original = output['items'][0]['feedback'] if role in contracts.ROLES else output
            record.update(status='ok', feedback=original)
        record['elapsed_ms'] = round((time.monotonic() - start) * 1000)
        publish(target, dict(record, sha256=digest(record)))
        return dict(record, cached=False, feedback=feedback)
