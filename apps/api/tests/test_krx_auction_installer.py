"""Exercise the generated LaunchAgent with fake dates and a recording interpreter."""

import plistlib
import runpy
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

INSTALLER = Path(__file__).resolve().parents[3] / 'scripts/install_krx_preopen_auction_launchd.py'
LABEL = 'com.kiseyno.kai-krx-auction'
REVISION = '7' * 40


@pytest.fixture
def installation(tmp_path):
    home = tmp_path / 'test & home'
    api = home / '.local/share/kai-krx-auction' / REVISION / 'apps/api'
    module = api / 'app/krx_archive/preopen_auction.py'
    module.parent.mkdir(parents=True)
    module.touch()
    live = home / 'kai-trading-core/apps/api'
    python = live / '.venv/bin/python'
    python.parent.mkdir(parents=True)
    python.write_text('#!/bin/sh\nprintenv KIS_APP_KEY && exit 1\nprintf "%s\\n" "$@"\n')
    python.chmod(0o700)
    credentials = live / '.env'
    credentials.write_text('KIS_APP_KEY=fixture-only\n')
    credentials.chmod(0o600)
    root = tmp_path / 'private quotes'
    root.mkdir(mode=0o700)
    plist = home / 'Library/LaunchAgents' / f'{LABEL}.plist'

    def install():
        return subprocess.run(
            [sys.executable, '-B', str(INSTALLER), '--revision', REVISION, '--root', str(root)],
            env={'HOME': str(home), 'PATH': '/usr/bin:/bin'}, capture_output=True, check=False,
        )

    return install, plist, api, root, credentials


def test_installation_only_writes_a_private_plist_for_the_immutable_release(installation):
    install, plist, api, root, credentials = installation
    result = install()
    assert result.returncode == 0, result.stderr
    body = plist.read_bytes()
    config = plistlib.loads(body)
    assert b'fixture-only' not in body + result.stdout + result.stderr
    assert plist.stat().st_mode & 0o777 == 0o600
    assert config['Label'] == LABEL
    assert config['WorkingDirectory'] == str(api)
    assert config['StartCalendarInterval'] == [{'Minute': 51}, {'Minute': 55}, {'Minute': 59}]
    assert not config.get('KeepAlive') and not config.get('RunAtLoad')
    assert config['ProgramArguments'][-4:] == ['--root', str(root), '--credentials', str(credentials)]
    assert not list(root.iterdir())


def test_only_kst_auction_slots_start_the_clean_interpreter(installation, tmp_path):
    install, plist, api, root, credentials = installation
    assert install().returncode == 0
    job = plistlib.loads(plist.read_bytes())
    clock = tmp_path / 'date'
    clock.write_text('#!/bin/sh\n[ "$TZ" = Asia/Seoul ] && [ "$1" = +%H%M ] && echo "$KST"\n')
    clock.chmod(0o700)
    for hhmm in ('0759', '0851', '0855', '0859', '0900', '0955', '1051'):
        result = subprocess.run(
            job['ProgramArguments'], cwd=api, check=True, capture_output=True, text=True,
            env={'PATH': f'{tmp_path}:/usr/bin:/bin', 'TZ': 'America/New_York',
                 'KST': hhmm, 'KIS_APP_KEY': 'inherited'},
        )
        expected = ['-B', '-m', 'app.krx_archive.preopen_auction', '--root', str(root),
                    '--credentials', str(credentials)]
        assert result.stdout.splitlines() == (expected if hhmm in ('0851', '0855', '0859', '0955') else [])


def test_unsafe_configuration_cannot_replace_a_prior_installation(installation):
    install, plist, _, root, credentials = installation
    assert install().returncode == 0
    plist.write_bytes(b'previous')
    root.chmod(0o755)
    assert install().returncode != 0
    root.chmod(0o700)
    credentials.chmod(0o644)
    assert install().returncode != 0
    assert plist.read_bytes() == b'previous'


@pytest.mark.parametrize('level', ['parent', 'revision', 'app', 'module', 'dependency'])
@pytest.mark.parametrize('unsafe', ['writable', 'symlink'])
def test_untrusted_release_cannot_replace_a_prior_installation(installation, tmp_path, level, unsafe):
    install, plist, api, _, _ = installation
    package = api / 'app/krx_archive'
    dependency = package / 'daily_broker.py'
    dependency.touch()
    target = {
        'parent': api.parents[2], 'revision': api.parents[1], 'app': api / 'app',
        'module': package / 'preopen_auction.py', 'dependency': dependency,
    }[level]
    target.chmod(0o755 if target.is_dir() else 0o644)
    assert install().returncode == 0
    plist.write_bytes(b'previous')
    if unsafe == 'writable':
        target.chmod(0o775 if target.is_dir() else 0o646)
    else:
        moved = target.rename(tmp_path / 'outside')
        target.symlink_to(moved, target_is_directory=moved.is_dir())
    assert install().returncode != 0
    assert plist.read_bytes() == b'previous'


def test_foreign_owned_module_cannot_receive_credentials(installation, monkeypatch):
    _, plist, api, root, _ = installation
    module = api / 'app/krx_archive/preopen_auction.py'
    lstat = Path.lstat

    def ownership(path):
        info = lstat(path)
        if path == module:
            return SimpleNamespace(st_mode=info.st_mode, st_uid=info.st_uid + 1)
        return info

    monkeypatch.setattr(Path, 'lstat', ownership)
    monkeypatch.setenv('HOME', str(plist.parents[2]))
    monkeypatch.setattr(sys, 'argv', [str(INSTALLER), '--revision', REVISION, '--root', str(root)])
    with pytest.raises(SystemExit) as failure:
        runpy.run_path(str(INSTALLER), run_name='__main__')
    assert failure.value.code == 2
    assert not plist.exists()
