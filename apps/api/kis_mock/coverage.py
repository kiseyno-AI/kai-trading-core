"""Check the mock path inventory against both checkouts without loading either app."""
import ast
from pathlib import Path
import sys

from .server import AUTH, routes


def check(exec_root: Path):
    expected = set()
    for root in (Path(__file__).resolve().parents[1], exec_root / 'apps/api'):
        app = root / 'app'
        if not (app / 'main.py').is_file():
            raise SystemExit(f'Invalid service directory {app}')
        for source in app.rglob('*.py'):
            raw = source.read_bytes()
            if b'/uapi/' not in raw and b'/oauth2/' not in raw:
                continue
            for node in ast.walk(ast.parse(raw)):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    path = node.value
                    if path.startswith(('/uapi/', '/oauth2/')) and not path.endswith('/'):
                        expected.add(path)
    supported = set(AUTH) | set(routes())
    if expected != supported:
        raise SystemExit(f'Missing {sorted(expected - supported)}, unused {sorted(supported - expected)}')
    print(f'{len(expected)} REST paths covered')


if __name__ == '__main__':
    if len(sys.argv) != 2:
        raise SystemExit('Provide the path to the Exec checkout')
    check(Path(sys.argv[1]))
