"""Run only the current Korean session's prospective stock observation step."""

import argparse
import json
import logging
import os
import shutil
from pathlib import Path

from dotenv import dotenv_values

from app.krx_archive import access
from app.krx_archive.preopen_auction import _private


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--credentials', type=Path, required=True)
    parser.add_argument('--check', action='store_true', help='Local configuration only')
    args = parser.parse_args(argv)
    os.umask(0o077)
    _private(args.credentials, directory=False)
    _private(args.archive)
    if args.archive.resolve() != args.archive:
        raise ValueError('physical archive required')
    allowed = {
        'KIS_APP_KEY', 'KIS_APP_SECRET', 'KIS_USE_MOCK', 'KIS_BASE_URL', 'KIS_TOKEN_CACHE_DIRECTORY',
        'KIS_MIN_REQUEST_INTERVAL_SECONDS', 'KIS_SHARED_REST_REAL_INTERVAL_SECONDS',
        'NAVER_SEARCH_CLIENT_ID', 'NAVER_SEARCH_CLIENT_SECRET', 'DART_API_KEY',
        'DATABASE_URL', 'POSTGRES_DB', 'POSTGRES_USER', 'POSTGRES_PASSWORD', 'POSTGRES_PORT', 'POSTGRES_HOST',
    }
    os.environ.update({k: v for k, v in dotenv_values(args.credentials, interpolate=False).items()
                       if k in allowed and v})
    os.environ['DB_AUTO_UPGRADE'] = 'false'
    # Providers capture settings on import.
    from app.analytics.event_monitor import run
    from app.core.settings import settings

    if args.check:
        result = {
            'status': 'configuration',
            'news': bool(settings.naver_search_client_id and settings.naver_search_client_secret),
            'dart': bool(settings.dart_api_key),
            'kis': bool(settings.kis_app_key and settings.kis_app_secret),
            'codex': bool(shutil.which('codex') and (Path.home() / '.codex/auth.json').is_file()),
        }
    else:
        result = run(args.archive)
    print(json.dumps({'at': access.now().isoformat(), **result}, sort_keys=True))


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    try:
        main()
    except Exception as exc:  # noqa: BLE001 - Do not retain URLs, documents or CLI output in launchd logs.
        raise SystemExit(f'Observation failed ({type(exc).__name__})') from None
