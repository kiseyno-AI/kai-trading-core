"""Local-only KIS domestic WebSocket fixtures.

Wire layouts pinned to koreainvestment/open-trading-api b0a0d33b, examples_user/
domestic_stock/domestic_stock_functions_ws.py (lines 65-80, 370-383, 442-448).
The lab never connects to KIS, imports a production service or places orders.
"""
from __future__ import annotations

import asyncio
import json
import secrets
import subprocess
from datetime import datetime
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect

from .quotes import domestic_tick, price_for

_TRADE = 'H0STCNT0'
_BOOK = 'H0STASP0'
_NOTICES = {'H0STCNI0', 'H0STCNI9'}
_TICK_SECONDS = 1.0
_HEARTBEAT_SECONDS = 30.0
_BOOK_FIELDS = [
    'MKSC_SHRN_ISCD', 'BSOP_HOUR', 'HOUR_CLS_CODE',
    *(f'{name}{i}' for name in ('ASKP', 'BIDP', 'ASKP_RSQN', 'BIDP_RSQN') for i in range(1, 11)),
    'TOTAL_ASKP_RSQN', 'TOTAL_BIDP_RSQN', 'OVTM_TOTAL_ASKP_RSQN', 'OVTM_TOTAL_BIDP_RSQN',
    'ANTC_CNPR', 'ANTC_CNQN', 'ANTC_VOL', 'ANTC_CNTG_VRSS', 'ANTC_CNTG_VRSS_SIGN',
    'ANTC_CNTG_PRDY_CTRT', 'ACML_VOL', 'TOTAL_ASKP_RSQN_ICDC', 'TOTAL_BIDP_RSQN_ICDC',
    'OVTM_TOTAL_ASKP_ICDC', 'OVTM_TOTAL_BIDP_ICDC', 'STCK_DEAL_CLS_CODE',
    'MID_PRC', 'MIDP_TOTAL_RSQN', 'MIDP_CLS_CODE', 'MARKET_CLS_CODE',
]
_NOTICE_FIELDS = (
    'CUST_ID ACNT_NO ODER_NO OODER_NO SELN_BYOV_CLS RCTF_CLS ODER_KIND ODER_COND '
    'STCK_SHRN_ISCD CNTG_QTY CNTG_UNPR STCK_CNTG_HOUR RFUS_YN CNTG_YN ACPT_YN BRNC_NO '
    'ODER_QTY ACNT_NAME ORD_COND_PRC ORD_EXG_GB POPUP_YN FILLER CRDT_CLS CRDT_LOAN_DATE '
    'CNTG_ISNM40 ODER_PRC'
).split()
_TRADE_FIELDS = (
    'MKSC_SHRN_ISCD STCK_CNTG_HOUR STCK_PRPR PRDY_VRSS_SIGN PRDY_VRSS PRDY_CTRT '
    'WGHN_AVRG_STCK_PRC STCK_OPRC STCK_HGPR STCK_LWPR ASKP1 BIDP1 CNTG_VOL ACML_VOL '
    'ACML_TR_PBMN SELN_CNTG_CSNU SHNU_CNTG_CSNU NTBY_CNTG_CSNU CTTR SELN_CNTG_SMTN '
    'SHNU_CNTG_SMTN CCLD_DVSN SHNU_RATE PRDY_VOL_VRSS_ACML_VOL_RATE OPRC_HOUR '
    'OPRC_VRSS_PRPR_SIGN OPRC_VRSS_PRPR HGPR_HOUR HGPR_VRSS_PRPR_SIGN HGPR_VRSS_PRPR '
    'LWPR_HOUR LWPR_VRSS_PRPR_SIGN LWPR_VRSS_PRPR BSOP_DATE NEW_MKOP_CLS_CODE TRHT_YN '
    'ASKP_RSQN1 BIDP_RSQN1 TOTAL_ASKP_RSQN TOTAL_BIDP_RSQN VOL_TNRT PRDY_SMNS_HOUR_ACML_VOL '
    'PRDY_SMNS_HOUR_ACML_VOL_RATE HOUR_CLS_CODE MRKT_TRTM_CLS_CODE VI_STND_PRC MARKET_CLS_CODE'
).split()


def _quote(tr_id: str, symbol: str, now: datetime, payload: Any) -> str:
    if isinstance(payload, str):
        return payload  # Explicit raw frame, e.g. batched or truncated ticks.
    if isinstance(payload, list):
        return f'0|{tr_id}|001|' + '^'.join(map(str, payload))
    p = price_for(symbol)
    tick = domestic_tick(symbol, p)
    hour = now.strftime('%H%M%S')
    if tr_id == _BOOK:
        columns = _BOOK_FIELDS
        row = [
            symbol, hour, '0', *(p + tick * n for n in range(1, 11)),
            *(p - tick * n for n in range(1, 11)), *([100] * 20),
            1000, 1000, 0, 0, 0, 0, 0, 0, 3, '0.00', 100000, 0, 0, 0, 0, '00', p, 0, '0', 'K',
        ]
    else:
        columns = _TRADE_FIELDS
        row = [
            symbol, hour, p, 2, 100, f'{10000 / (p - 100):.2f}', p, p - 50, p + 200, p - 200,
            p + tick, p - tick, 10, 100000, p * 100000, 450, 550, 100, '122.22', 45000, 55000,
            '1', '55.00', '100.00', '090000', 2, 50, hour, 5, -200, hour, 2, 200,
            now.strftime('%Y%m%d'), '20', 'N', 100, 100, 1000, 1000, '1.00', 100000,
            '100.00', '0', '00', p - 100, 'K',
        ]
    overrides = payload or {}
    fields = [overrides.get(col, value) for col, value in zip(columns, row, strict=True)]
    return f'0|{tr_id}|001|' + '^'.join(map(str, fields))


def _encrypt_notice(payload: dict | list | str, *, key: str, iv: str) -> str:
    if isinstance(payload, dict):
        payload = [payload.get(col, '') for col in _NOTICE_FIELDS]
    if isinstance(payload, list):
        payload = '^'.join(map(str, payload))
    # Match the existing Core consumer without adding an encryption dependency.
    return subprocess.run(
        ['openssl', 'enc', '-aes-256-cbc', '-base64', '-A',
         '-K', key.encode().hex(), '-iv', iv.encode().hex()],
        input=payload, capture_output=True, text=True, check=True, timeout=3,
    ).stdout


async def _publish(ws: WebSocket, lab, active: dict[tuple[str, str], Any]) -> None:
    loop = asyncio.get_running_loop()
    ping_at = loop.time() + _HEARTBEAT_SECONDS
    while True:
        await asyncio.sleep(_TICK_SECONDS)
        now = lab.now()
        if loop.time() >= ping_at:
            await ws.send_json({'header': {'tr_id': 'PINGPONG', 'datetime': now.strftime('%Y%m%d%H%M%S')}})
            ping_at = loop.time() + _HEARTBEAT_SECONDS
        for channel in tuple(active):
            if channel in active and active[channel] is not None:
                await ws.send_text(_quote(*channel, now, active[channel]))


def _read_request(text: str) -> tuple[dict, str, str]:
    try:
        message = json.loads(text)
        header = message['header']
        if isinstance(header, dict) and header.get('tr_id') == 'PINGPONG':
            return header, 'PINGPONG', ''
        details = message['body']['input']
        tr_id, key = details['tr_id'], details['tr_key']
        if isinstance(header, dict) and isinstance(tr_id, str) and isinstance(key, str):
            return header, tr_id, key
    except (ValueError, TypeError, KeyError, RecursionError):
        pass
    return {}, '', ''


async def _listen(ws: WebSocket, lab, active: dict[tuple[str, str], Any]) -> None:
    while True:
        message = await ws.receive()
        if message['type'] == 'websocket.disconnect':
            return
        header, tr_id, key = _read_request(message.get('text') or '')
        if header.get('tr_id') == 'PINGPONG':
            continue
        action = header.get('tr_type')
        event = lab.next_event('WS', tr_id, key)
        await asyncio.sleep(event['delay_ms'] / 1000)
        outcome, payload = event['outcome'], event.get('payload')
        if outcome == 'disconnect':
            await ws.close(code=1011)
            return
        if outcome == 'timeout':
            continue
        notice = tr_id in _NOTICES
        valid_channel = bool(key.strip()) if notice else tr_id in (_TRADE, _BOOK) and key in lab.symbols
        channel = (tr_id, key)
        reply = {'tr_id': tr_id, 'tr_key': key, 'encrypt': 'Y' if notice else 'N'}
        error = None
        if header.get('approval_key') != lab.approval_key or outcome == 'unauthorized':
            error = ('LAB_AUTH', 'INVALID APPROVAL KEY')
        elif action not in ('1', '2') or not valid_channel:
            error = ('LAB_INPUT', 'INVALID SUBSCRIPTION')
        elif outcome in ('business', 'http500'):
            error = ('LAB_REJECT', 'SUBSCRIBE FAILED')
        elif action == '2' and channel not in active:
            error = ('OPSP0003', 'NOT IN SUBSCRIBE')
        elif action == '1' and channel in active:
            error = ('OPSP0002', 'ALREADY IN SUBSCRIBE')
        elif outcome == 'throttle' or (action == '1' and len(active) >= lab.ws_limit):
            error = ('OPSP0008', 'MAX SUBSCRIBE OVER')
        if error:
            body = {'rt_cd': '1', 'msg_cd': error[0], 'msg1': error[1]}
            if outcome == 'business' and isinstance(payload, dict):
                body.update(payload)
            await ws.send_json({'header': reply, 'body': body})
            continue
        if action == '2':
            del active[channel]
            await ws.send_json({'header': reply, 'body': {
                'rt_cd': '0', 'msg_cd': 'OPSP0001', 'msg1': 'UNSUBSCRIBE SUCCESS',
            }})
            continue
        keys = {'key': secrets.token_hex(16), 'iv': secrets.token_hex(8)} if notice else {}
        await ws.send_json({'header': reply, 'body': {
            'rt_cd': '0', 'msg_cd': 'OPSP0000', 'msg1': 'SUBSCRIBE SUCCESS', 'output': keys,
        }})
        active[channel] = None
        if outcome == 'malformed':
            await ws.send_text(f'{int(notice)}|{tr_id}|001|invalid')
        elif outcome == 'empty':
            continue
        elif notice:
            # Never synthesize a fill on subscription. Only an explicit fixture emits once.
            if payload:
                text = await asyncio.to_thread(_encrypt_notice, payload, **keys)
                await ws.send_text(f'1|{tr_id}|001|{text}')
        else:
            await ws.send_text(_quote(*channel, lab.now(), payload))
            active[channel] = {} if payload is None else payload


async def serve_stream(websocket: WebSocket, lab) -> None:
    await websocket.accept()
    active: dict[tuple[str, str], Any] = {}
    # Keep existing quotes flowing while a later acknowledgement is delayed.
    try:
        async with asyncio.TaskGroup() as tasks:
            publisher = tasks.create_task(_publish(websocket, lab, active))
            try:
                await _listen(websocket, lab, active)
            finally:
                publisher.cancel()
    except* WebSocketDisconnect:
        pass
