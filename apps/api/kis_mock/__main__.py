import argparse

import uvicorn

from .server import create_app


def main():
    parser = argparse.ArgumentParser(description='Run isolated KIS fixtures on IPv4 loopback')
    parser.add_argument('--port', type=int, default=18765)
    parser.add_argument('--seed', type=int, default=42)
    timing = parser.add_mutually_exclusive_group()
    timing.add_argument('--fast', action='store_true', help='Disable default simulated latency')
    timing.add_argument('--observed', action='store_true', help='Use approximate slow Core audit percentiles')
    parser.add_argument('--ws-limit', type=int, default=40)
    parser.add_argument('--rest-limit', type=int, help='Inject EGW00201 above this rolling 1s count')
    parser.add_argument('--daily-limit', type=int, help='Optional scenario limit per KST day')
    args = parser.parse_args()
    if not 1024 <= args.port <= 65535 or not 0 < args.ws_limit <= 100:
        parser.error('Invalid port or WS budget')
    if any(value is not None and value <= 0 for value in (args.rest_limit, args.daily_limit)):
        parser.error('REST budgets must be positive')
    uvicorn.run(create_app(seed=args.seed, latency=not args.fast, ws_limit=args.ws_limit,
                           rest_limit=args.rest_limit, daily_limit=args.daily_limit, observed=args.observed),
                host='127.0.0.1', port=args.port, access_log=False, proxy_headers=False)


if __name__ == '__main__':
    main()
