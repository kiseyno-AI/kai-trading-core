"""Loopback-only KIS test server. No provider client, credentials or database."""
from __future__ import annotations

import asyncio
from collections import Counter, deque
from datetime import datetime, timedelta
import random
import time
from typing import Any, Literal
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.responses import JSONResponse, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .budget import latency_ms
from .quotes import ETF_SYMBOLS

KST = ZoneInfo('Asia/Seoul')
_FIXED_SYMBOLS = ('005930', '000660', '005745', '448900', '131090', '371950')
_SYNTHETIC_COUNT = 100 - len(_FIXED_SYMBOLS) - len(ETF_SYMBOLS)
SYMBOLS = _FIXED_SYMBOLS + tuple(f'{i:06d}' for i in range(1, _SYNTHETIC_COUNT + 1)) + ETF_SYMBOLS
AUTH = ('/oauth2/tokenP', '/oauth2/revokeP', '/oauth2/Approval', '/uapi/hashkey')


class Rule(BaseModel):
    model_config = ConfigDict(extra='forbid')
    path: str
    tr_id: str | None = None
    symbol: str | None = None
    outcome: Literal['success', 'business', 'throttle', 'unauthorized', 'http500',
                     'timeout', 'disconnect', 'empty', 'malformed', 'accepted_disconnect', 'http429',
                     'ledger_throttle'] = 'success'
    times: int = Field(default=1, ge=1, le=1_000_000)
    delay_ms: int | None = Field(default=None, ge=0, le=120_000)
    fill: Literal['full', 'partial', 'open', 'reject'] = 'full'
    payload: dict[str, Any] | list | str | None = None
    tr_cont: Literal['', 'F', 'M', 'D', 'E'] = ''


class Clock(BaseModel):
    model_config = ConfigDict(extra='forbid')
    as_of: AwareDatetime


class Scenarios(BaseModel):
    model_config = ConfigDict(extra='forbid')
    rules: list[Rule] = Field(max_length=1000)


class Lab:
    approval_key = 'kis-lab-approval'
    symbols = SYMBOLS

    def __init__(self, *, seed: int = 42, latency: bool = True, ws_limit: int = 40,
                 rest_limit: int | None = None, daily_limit: int | None = None, observed: bool = False):
        self.ws_limit = ws_limit
        self.rest_limit = rest_limit
        self.daily_limit = daily_limit
        self.days: Counter[str] = Counter()
        self.exceeded: Counter[str] = Counter()
        self.status: Counter[str] = Counter()
        self.trs: Counter[str] = Counter()
        self.latency = latency
        self.observed = observed
        self.random = random.Random(seed)
        self.rules: list[Rule] = []
        self.hours: Counter[str] = Counter()
        self.paths: Counter[str] = Counter()
        self.outcomes: Counter[str] = Counter()
        self.recent: deque[float] = deque()
        self.peak = 0
        self.ledger = None
        self.fixed_time: datetime | None = None

    def now(self) -> datetime:
        return self.fixed_time or datetime.now(KST)

    def next_event(self, path: str, tr_id: str, symbol: str) -> dict:
        # Consume a matching rule before yielding so concurrent calls cannot reuse it.
        event: dict[str, Any] = {'outcome': 'success'}
        for i, rule in enumerate(self.rules):
            if (rule.path == path and rule.tr_id in (None, tr_id)
                    and rule.symbol in (None, symbol)):
                event = rule.model_dump(exclude_none=True)
                rule.times -= 1
                if not rule.times:
                    self.rules.pop(i)
                break
        if 'delay_ms' not in event:
            if event['outcome'] == 'timeout':
                event['delay_ms'] = 1000 if path == 'WS' else 16000
            else:
                mode = 'observed' if self.observed and path != 'WS' else 'normal'
                event['delay_ms'] = latency_ms(self.random, mode) if self.latency else 0
        self.paths[path] += 1
        if tr_id:
            self.trs[tr_id] += 1
        if path != 'WS':
            timestamp = self.now()
            day = timestamp.date().isoformat()
            self.days[day] += 1
            self.hours[timestamp.strftime('%Y-%m-%dT%H:00+09:00')] += 1
            now = time.monotonic()
            while self.recent and self.recent[0] <= now - 1:
                self.recent.popleft()
            self.recent.append(now)
            self.peak = max(self.peak, len(self.recent))
            over_second = self.rest_limit and len(self.recent) > self.rest_limit
            over_day = self.daily_limit and self.days[day] > self.daily_limit
            if over_second or over_day:
                self.exceeded['day' if over_day else 'second'] += 1
                event = {'outcome': 'throttle', 'delay_ms': 0}
        self.outcomes[event['outcome']] += 1
        return event


def create_app(*, seed: int = 42, latency: bool = True, ws_limit: int = 40,
               rest_limit: int | None = None, daily_limit: int | None = None, observed: bool = False) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=['127.0.0.1', 'localhost', 'testserver'])

    def new_lab():
        return Lab(seed=seed, latency=latency, ws_limit=ws_limit,
                   rest_limit=rest_limit, daily_limit=daily_limit, observed=observed)

    @app.post('/__lab/reset')
    async def reset():
        app.state.lab = new_lab()
        return {'reset': True}

    app.state.lab = new_lab()

    @app.post('/__lab/clock')
    async def clock(body: Clock):
        lab = app.state.lab
        value = body.as_of.astimezone(KST)
        if (lab.fixed_time or lab.ledger) and value < lab.now():
            raise HTTPException(409, 'Reset the lab before rewinding broker time')
        lab.fixed_time = value
        return {'as_of': value.isoformat()}

    @app.get('/__lab/symbols')
    async def symbols():
        return {'symbols': SYMBOLS}

    @app.get('/__lab/stats')
    async def stats():
        lab = app.state.lab
        return {'total': sum(lab.paths.values()), 'by_path': lab.paths,
                'by_tr': lab.trs, 'daily_rest': lab.days, 'quota_exceeded': lab.exceeded,
                'http_status': lab.status,
                'outcomes': lab.outcomes, 'hourly_rest': lab.hours,
                'peak_rest_per_second': lab.peak, 'remaining_rules': len(lab.rules)}

    @app.post('/__lab/scenarios')
    async def scenarios(body: Scenarios):
        for rule in body.rules:
            path = rule.path
            if path not in (*AUTH, 'WS') and path not in routes():
                raise HTTPException(422, 'Unknown mock path')
            if rule.outcome == 'accepted_disconnect' and path.rsplit('/', 1)[-1] not in ORDER_POSTS:
                raise HTTPException(422, 'accepted_disconnect requires an order')
        app.state.lab.rules = body.rules
        return {'loaded': len(body.rules)}

    @app.websocket('/')
    @app.websocket('/tryitout')
    @app.websocket('/tryitout/{tr_id}')
    async def websocket(websocket: WebSocket):
        from .stream import serve_stream
        await serve_stream(websocket, app.state.lab)

    @app.api_route('/{resource:path}', methods=['GET', 'POST'])
    async def dispatch(resource: str, request: Request):
        lab = app.state.lab
        response = await respond(resource, request)
        lab.status[str(response.status_code)] += 1
        return response

    async def respond(resource: str, request: Request):
        path = '/' + resource
        if path not in AUTH and path not in routes():
            raise HTTPException(404, 'Unsupported KIS resource')
        if request.method != method_for(path):
            raise HTTPException(405)
        lab = app.state.lab
        tr_id = request.headers.get('tr_id', '')
        raw = request.query_params
        if request.method == 'POST' and await request.body():
            try:
                raw = await request.json()
            except ValueError as exc:
                raise HTTPException(400, 'Invalid JSON') from exc
            if not isinstance(raw, dict):
                raise HTTPException(400, 'Expected an object')
        params = {k.upper(): str(v) for k, v in raw.items()}
        symbol = next((params.get(k) for k in (
            'PDNO', 'FID_INPUT_ISCD', 'FID_INPUT_ISCD_1', 'SYMB', 'SHTN_PDNO', 'MKSC_SHRN_ISCD', 'ITEM_CD',
        ) if params.get(k)), '')
        clock_at_start = lab.fixed_time
        event = lab.next_event(path, tr_id, symbol)
        headers = {'tr_id': tr_id, 'tr_cont': event.get('tr_cont', '')}
        if path not in AUTH and tr_id not in routes()[path]:
            return JSONResponse(error('EGW00200', 'Unexpected tr_id'), 400)
        # No state is shared across resets, even for outstanding delayed calls.
        if event['delay_ms']:
            await asyncio.sleep(event['delay_ms'] / 1000)
        if lab is not app.state.lab:
            raise HTTPException(409, 'Scenario reset during request')
        # Clock changes and order recording run on one event loop. Reject
        # requests delayed across a clock change before they touch the ledger.
        if clock_at_start != lab.fixed_time:
            raise HTTPException(409, 'Broker clock changed during request')
        outcome = event['outcome']
        if outcome == 'malformed':
            return Response('{', media_type='application/json')
        if outcome == 'disconnect':
            return truncated_response()
        if outcome in ERRORS:
            status, code = ERRORS[outcome]
            return JSONResponse(event.get('payload', error(code, outcome)), status, headers=headers)
        if 'payload' in event:
            return JSONResponse(event['payload'], headers=headers)
        if outcome == 'empty':
            return JSONResponse({}, headers=headers)
        if path in AUTH:
            return JSONResponse(auth_response(path, lab))
        from .quotes import QUOTE_ROUTES, quote_payload
        from .trading import Ledger

        try:
            if path in QUOTE_ROUTES:
                result = quote_payload(path, params, lab.symbols, lab.now())
            else:
                if lab.ledger is None:
                    lab.ledger = Ledger(lab.symbols)
                result = lab.ledger.request(path, tr_id, params, lab.now(), fill=event.get('fill', 'full'))
        except (ValueError, KeyError):
            return JSONResponse(error('MCA00001', 'Invalid parameters or unknown symbol'), headers=headers)
        if outcome == 'accepted_disconnect':
            return truncated_response()
        if 'tr_cont' in result:
            headers['tr_cont'] = result.pop('tr_cont')
        return JSONResponse({'rt_cd': '0', 'msg_cd': 'MCA00000', 'msg1': '정상처리 되었습니다.',
                             **result}, headers=headers)

    return app


ORDER_POSTS = {'order', 'order-cash', 'order-rvsecncl'}
ERRORS = {'business': (200, 'APBK0919'), 'throttle': (500, 'EGW00201'), 'http429': (429, 'EGW00201'),
          'unauthorized': (401, 'EGW00123'), 'http500': (500, 'EGW00001'),
          'ledger_throttle': (500, 'EGW00215')}


def error(code: str, reason: str) -> dict:
    return {'rt_cd': '1', 'msg_cd': code, 'msg1': reason}


def method_for(path: str) -> str:
    return 'POST' if path in AUTH or path.split('/')[-1] in ORDER_POSTS else 'GET'


def routes() -> dict[str, tuple[str, ...]]:
    from .quotes import QUOTE_ROUTES
    from .trading import TRADING_ROUTES
    return QUOTE_ROUTES | TRADING_ROUTES


def truncated_response() -> Response:
    # A loopback HTTP client must see an incomplete response, not a valid rejection.
    return Response(b'{', headers={'content-length': '100'}, media_type='application/json')


def auth_response(path: str, lab: Lab) -> dict:
    if path == '/oauth2/Approval':
        return {'approval_key': lab.approval_key}
    if path == '/oauth2/revokeP':
        return {'code': 200, 'message': 'success'}
    if path == '/uapi/hashkey':
        return {'HASH': 'A' * 64}
    return {'access_token': 'kis-lab-token', 'token_type': 'Bearer', 'expires_in': 86400,
            'access_token_token_expired': (lab.now() + timedelta(days=1)).strftime('%Y-%m-%d %H:%M:%S')}
