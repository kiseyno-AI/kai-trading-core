import json
import shutil

import pytest

from app.agent_cli import shadow
from app.agent_context.codex_contract import snapshot, verify

SIGNAL = 'signal-decider'
TACTICAL = 'short-term-decider'


@pytest.mark.parametrize('role', [SIGNAL, TACTICAL, 'technical-summarizer', 'fundamental-summarizer'])
def test_verified_contract_binds_exact_cli_profile_without_persisting_text_or_paths(role):
    instructions, options = shadow.profile(role)
    before = snapshot(role, instructions, options)
    after = snapshot(role, instructions, options)
    proof = verify(before, after)
    assert proof['role'] == role
    assert proof['provider'] == 'codex_cli'
    assert proof['verified'] is True
    assert proof['profile_sha256'] == shadow.digest([instructions, options])
    encoded = json.dumps(proof)
    assert len(encoded) < 1024
    assert str(shadow.ROLE_ROOT) not in encoded and 'AGENTS.md' not in encoded


@pytest.fixture
def isolated_profile(tmp_path, monkeypatch):
    root = tmp_path.resolve() / 'contracts'
    canonical = root / 'codex' / 'v1' / SIGNAL / 'AGENTS.md'
    canonical.parent.mkdir(parents=True)
    shutil.copyfile(shadow.ROLE_ROOT / 'v1' / SIGNAL / 'AGENTS.md', canonical)
    local = root / 'codex' / SIGNAL
    shutil.copytree(shadow.ROLE_ROOT / SIGNAL, local)
    monkeypatch.setattr(shadow, 'ROLE_ROOT', local.parent)
    return local, canonical


def test_rejects_injected_instructions_wrong_role_and_config_override():
    instructions, options = shadow.profile(SIGNAL)
    for role, text, config in (
        ('technical-summarizer', instructions, options),
        (TACTICAL, instructions, options),
        (SIGNAL, instructions + ' extra', options),
        (SIGNAL, instructions, options | {'timeout_seconds': float(options['timeout_seconds'])}),
        (SIGNAL, instructions, options | {'provider': 'other'}),
    ):
        with pytest.raises(ValueError):
            snapshot(role, text, config)


@pytest.mark.parametrize('filename', ['AGENTS.md', 'MEMORY.md', 'skills/analysis/SKILL.md', 'config.toml', 'canonical'])
def test_rejects_replacement_even_with_identical_bytes(isolated_profile, filename):
    local, canonical = isolated_profile
    path = canonical if filename == 'canonical' else local / filename
    before = snapshot(SIGNAL, *shadow.profile(SIGNAL))
    replacement = path.with_suffix('.replacement')
    shutil.copyfile(path, replacement)
    replacement.replace(path)
    after = snapshot(SIGNAL, *shadow.profile(SIGNAL))
    assert before['profile_sha256'] == after['profile_sha256']
    with pytest.raises(ValueError):
        verify(before, after)


def test_rejects_changed_canonical_contract_even_if_new_profile_matches_disk(isolated_profile):
    _, canonical = isolated_profile
    original = shadow.profile(SIGNAL)
    before = snapshot(SIGNAL, *original)
    canonical.write_text('replaced contract', encoding='utf-8')
    with pytest.raises(ValueError):
        snapshot(SIGNAL, *original)
    after = snapshot(SIGNAL, *shadow.profile(SIGNAL))
    assert before['canonical_sha256'] != after['canonical_sha256']
    assert before['profile_sha256'] != after['profile_sha256']
    with pytest.raises(ValueError):
        verify(before, after)


def test_rejects_symlinked_ancestor_and_oversized_file(isolated_profile):
    local, canonical = isolated_profile
    original = shadow.profile(SIGNAL)
    saved = (local / 'skills').rename(local / 'original')
    (local / 'skills').symlink_to(saved, target_is_directory=True)
    with pytest.raises(ValueError):
        snapshot(SIGNAL, *original)
    (local / 'skills').unlink()
    saved.rename(local / 'skills')
    canonical.write_bytes(b'x' * (1024 * 1024 + 1))
    with pytest.raises(ValueError):
        snapshot(SIGNAL, *shadow.profile(SIGNAL))


def test_rejects_malformed_or_missing_pre_and_post_observations():
    before = snapshot(SIGNAL, *shadow.profile(SIGNAL))
    for after in (before, None, {}, before | {'role': TACTICAL}, before | {'files_sha256': 'bad'}):
        with pytest.raises(ValueError):
            verify(before, after)
    with pytest.raises(ValueError):
        verify({}, {})


def test_release_needs_only_codex_tree_for_daily_and_side_contracts(tmp_path, monkeypatch):
    from app.agent_context.roles import DEFAULT_AGENT_NAMES
    from app.side_agents import client

    root = tmp_path.resolve() / 'runtime_contracts' / 'codex'
    shutil.copytree(shadow.ROLE_ROOT, root)
    monkeypatch.setenv('HOME', str(tmp_path))
    assert client.CONTRACTS == shadow.ROLE_ROOT / 'v1'
    monkeypatch.setattr(shadow, 'ROLE_ROOT', root)
    monkeypatch.setattr(client, 'CONTRACTS', root / 'v1')

    roles = {*DEFAULT_AGENT_NAMES, *client.SIDE_AGENT_NAMES, 'weekly-learning-analyst'}
    assert {path.parent.name for path in (root / 'v1').glob('*/AGENTS.md')} == roles
    for name in DEFAULT_AGENT_NAMES:
        prompt, options = shadow.profile(name)
        assert prompt.endswith((root / 'v1' / name / 'AGENTS.md').read_text(encoding='utf-8').strip())
        if name in {SIGNAL, TACTICAL, 'technical-summarizer', 'fundamental-summarizer'}:
            assert verify(snapshot(name, prompt, options), snapshot(name, prompt, options))['verified']
    for name in client.SIDE_AGENT_NAMES:
        assert client.analyst_contract(name) == (root / 'v1' / name / 'AGENTS.md').read_bytes()


@pytest.mark.parametrize('role, period', [(TACTICAL, 'expected_holding_period'), (SIGNAL, 'suggested_holding_period')])
def test_trigger_wait_confidence_has_one_scored_event_and_a_role_specific_deadline(role, period):
    instructions, _ = shadow.profile(role)
    assert 'target before the stop' in instructions
    assert f'upper bound of `{period}`' in instructions
    assert 'profitable timeout' in instructions
    assert 'break-even' in instructions


@pytest.mark.parametrize('role, setup', [(TACTICAL, 'breakout'), (SIGNAL, 'pullback')])
def test_wait_deciders_explain_invalidation_and_leave_executable_pricing_to_core(role, setup):
    instructions, _ = shadow.profile(role)
    assert 'Core computes a separate paper entry limit and quantity' in instructions
    assert 'ATR' in instructions and 'net reward/risk' in instructions
    assert 'structural bounds' in instructions
    assert 'hard invalidation' in instructions and 'invalidation_conditions' in instructions
    assert 'target_price' in instructions and 'supporting_evidence' in instructions
    assert setup in instructions
