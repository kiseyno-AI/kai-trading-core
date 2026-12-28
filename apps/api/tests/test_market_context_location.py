from app.side_agents import store


def test_release_reads_the_scheduler_store_without_moving_local_writes(tmp_path, monkeypatch):
    release = tmp_path / 'release'
    checkout = tmp_path / 'checkout'
    source = release / 'apps/api/app/side_agents/store.py'
    source.parent.mkdir(parents=True)
    monkeypatch.setattr(store, '__file__', str(source))
    monkeypatch.setattr(store.settings, 'side_agents_output_dir', '')
    shared = checkout / 'apps/api/.env'
    shared.parent.mkdir(parents=True)
    shared.touch()
    (release / 'apps/api/.env').symlink_to(shared)
    writer = store.SideAgentStore(checkout / 'var/side-agents')
    writer.write_result('market-context-analyst', '2026-12-24', {'id': 1})
    reader = store.SideAgentStore(store.market_context_read_dir())
    assert reader.load_result('market-context-analyst', '2026-12-24') == {'id': 1}
    assert store.SideAgentStore().root == release / 'var/side-agents'
    explicit = tmp_path / 'override'
    monkeypatch.setattr(store.settings, 'side_agents_output_dir', str(explicit))
    assert store.market_context_read_dir() == explicit


def test_unrelated_env_link_never_selects_another_store(tmp_path, monkeypatch):
    source = tmp_path / 'apps/api/app/side_agents/store.py'
    source.parent.mkdir(parents=True)
    monkeypatch.setattr(store, '__file__', str(source))
    monkeypatch.setattr(store.settings, 'side_agents_output_dir', '')
    env = tmp_path / 'apps/api/.env'
    assert store.market_context_read_dir() == store.default_output_dir()
    env.symlink_to(tmp_path / 'secret.env')
    assert store.market_context_read_dir() == store.default_output_dir()
