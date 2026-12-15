"""Verify the role profile actually sent to a daily Codex agent."""

import hashlib
import re
import tomllib

from app.agent_cli import shadow
from app.agent_context.model_identity import DECIDER_ROLES, RUNTIME_CONTRACT_VERSION
from app.agent_context.safe_file import SafeFileReadError, read_bounded_regular_file

VERIFIED_ROLES = DECIDER_ROLES | shadow.ASTRA_SUMMARIZERS
_DIGESTS = ('canonical_sha256', 'profile_sha256', 'files_sha256')


def snapshot(role: str, instructions: str, options: dict) -> dict:
    """Reconstruct the CLI profile independently from bounded regular files."""
    if not isinstance(role, str) or role not in VERIFIED_ROLES:
        raise ValueError('invalid Codex agent role')
    root = shadow.ROLE_ROOT / role
    canonical = shadow.ROLE_ROOT.parent / 'openclaw' / RUNTIME_CONTRACT_VERSION / role / 'AGENTS.md'
    documents = (root / 'AGENTS.md', root / 'MEMORY.md', root / 'skills/analysis/SKILL.md', canonical)
    evidence = {}

    def read(path):
        source = read_bounded_regular_file(path, max_bytes=1024 * 1024)
        evidence[path] = (hashlib.sha256(source.content).hexdigest(), source.fingerprint, source.path_fingerprint)
        return source.content.decode('utf-8')

    try:
        parts = [read(path).strip() for path in documents]
        config = tomllib.loads(read(root / 'config.toml'))
        if (not all(parts) or '\n'.join(parts) != instructions
                or set(config) != {'timeout_seconds', 'reasoning_effort'}
                or type(config['timeout_seconds']) is not int or not 10 <= config['timeout_seconds'] <= 600
                or not shadow.valid_effort(role, config['reasoning_effort'])):
            raise ValueError
        schema = shadow.output_schema(role)
        if schema is not None:
            config['schema'] = schema
        # JSON also distinguishes values Python compares equal, such as 180 and 180.0.
        if not isinstance(options, dict) or shadow.digest(config) != shadow.digest(options):
            raise ValueError
        return {
            'role': role,
            'canonical_sha256': evidence[canonical][0],
            'profile_sha256': shadow.digest([instructions, options]),
            'files_sha256': shadow.digest(list(evidence.values())),
        }
    except (SafeFileReadError, OSError, TypeError, ValueError):
        raise ValueError('invalid Codex agent profile') from None


def verify(before: dict, after: dict) -> dict:
    """Publish only compact provenance when both independent observations match."""
    if (not isinstance(before, dict) or not isinstance(after, dict)
            or before is after or before != after or set(before) != {'role', *_DIGESTS}
            or not isinstance(before['role'], str) or before['role'] not in VERIFIED_ROLES
            or any(not isinstance(before[k], str) or not re.fullmatch('[a-f0-9]{64}', before[k]) for k in _DIGESTS)):
        raise ValueError('Codex agent contract changed or missing')
    return {
        **before, 'provider': 'codex_cli', 'version': RUNTIME_CONTRACT_VERSION,
        'status': 'verified', 'verified': True,
    }
