"""Write a user LaunchAgent for an already verified KRX opening-auction release."""

import argparse
import os
import plistlib
import re
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile

LABEL = 'com.kiseyno.kai-krx-auction'


def _trusted(path: Path, *, tree: bool) -> bool:
    info = path.lstat()
    if info.st_uid != os.getuid() or info.st_mode & 0o022:
        return False
    if stat.S_ISDIR(info.st_mode):
        return not tree or all(_trusted(child, tree=True) for child in path.iterdir())
    return tree and stat.S_ISREG(info.st_mode)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--revision', required=True)
    parser.add_argument('--root', type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch('[0-9a-f]{40}', args.revision):
        parser.error('expected a full Git revision')

    # Resolve a relocated home once. Below it, reject links and check all importable code.
    home = Path.home().resolve(strict=True)
    releases = home / '.local/share/kai-krx-auction'
    release = releases / args.revision
    parents = (home, home / '.local', releases.parent, releases)
    try:
        if not all(_trusted(path, tree=False) for path in parents) or not _trusted(release, tree=True):
            parser.error('unsafe auction release')
    except OSError:
        parser.error('cannot verify auction release')
    api = release / 'apps/api'
    live = home / 'kai-trading-core/apps/api'
    python = live / '.venv/bin/python'
    credentials = live / '.env'
    if not (api / 'app/krx_archive/preopen_auction.py').is_file() or not os.access(python, os.X_OK):
        parser.error('missing release or runtime')
    for path, mode in ((args.root, 0o700), (credentials, 0o600)):
        if (not path.is_absolute() or path.is_symlink() or not path.exists()
                or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o777 != mode):
            parser.error('expected a private archive and credentials')
    if not args.root.is_dir() or not credentials.is_file():
        parser.error('invalid archive or credentials')

    job = {
        'Label': LABEL,
        'WorkingDirectory': str(api),
        'StartCalendarInterval': [{'Minute': m} for m in (51, 55, 59)],
        # Host DST changes the hour. Ignore coalesced wake-ups outside these KST slots.
        'EnvironmentVariables': {'PATH': '/usr/bin:/bin'},
        'ProgramArguments': [
            '/bin/sh', '-c',
            'case "$(TZ=Asia/Seoul date +%H%M)" in 0[89]5[159]) umask 077; exec "$@" ;; esac',
            LABEL, '/usr/bin/env', '-i', f'HOME={home}', 'PATH=/usr/bin:/bin', 'DB_AUTO_UPGRADE=false',
            str(python), '-B', '-m', 'app.krx_archive.preopen_auction',
            '--root', str(args.root), '--credentials', str(credentials),
        ],
    }
    destination = home / 'Library/LaunchAgents' / f'{LABEL}.plist'
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, delete=False) as staged:
        plistlib.dump(job, staged)
    os.replace(staged.name, destination)
    print(destination)


if __name__ == '__main__':
    main()
