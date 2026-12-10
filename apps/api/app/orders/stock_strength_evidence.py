"""Optional, preopen original-price evidence; never quantity or price authority."""

import asyncio
from collections import OrderedDict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import tempfile
from time import monotonic
from typing import Any

from app.agent_context.evaluation_refresh import default_marker_dir
from app.brokers.kis.provider import kis_real_client
from app.eod.kis_final_bar_repair import extract_kis_final_bars
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.market.symbol_codes import is_canonical_krx_short_code
from app.orders.next_open_execution import _specific_snapshot_krx_market


SCHEMA_VERSION = 'krx_stock_strength_history_v1'
SOURCE = 'kis_original_daily_history'
WAIT_SECONDS = 2.0
MAX_KEYS = 256
MAX_CONCURRENCY = 4
RETRY_SECONDS = 300
MAX_ATTEMPTS = 3


def _sha(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _time(value: Any) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('stock_strength_aware_time_required')
    return parsed.astimezone(timezone.utc)


def _positive(value: Any) -> str:
    if isinstance(value, bool):
        raise ValueError('stock_strength_invalid_close')
    parsed = Decimal(str(value))
    if not parsed.is_finite() or parsed <= 0:
        raise ValueError('stock_strength_invalid_close')
    return str(parsed)


class StockStrengthEvidence:
    """One bounded background load per series, shared across roles/accounts.

    Only immutable positive series are persisted. Missing evidence is an empty
    result; callers retain their existing policy and handoff behavior.
    """

    def __init__(self, *, client: Any = None, root: Path | None = None, clock: Any = None) -> None:
        self.client = client if client is not None else kis_real_client
        self.root = root if root is not None else default_marker_dir() / 'stock-strength'
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self._loads: OrderedDict[tuple, asyncio.Task] = OrderedDict()
        self._attempts: dict[tuple, tuple[int, datetime]] = {}
        self._slots = asyncio.Semaphore(MAX_CONCURRENCY)

    @staticmethod
    def _binding(row: Any, snapshot: Any, as_of: datetime) -> dict:
        day = row.target_trade_date
        source = KRX_EXCHANGE_CALENDAR.previous_session(day.isoformat()).date()
        dates = [item.date().isoformat() for item in KRX_EXCHANGE_CALENDAR.sessions_window(source.isoformat(), -21)]
        opened = KRX_EXCHANGE_CALENDAR.session_open(day.isoformat()).to_pydatetime()
        target_closed = KRX_EXCHANGE_CALENDAR.session_close(day.isoformat()).to_pydatetime()
        closed = KRX_EXCHANGE_CALENDAR.session_close(source.isoformat()).to_pydatetime()
        market = _specific_snapshot_krx_market(snapshot)
        if (
            not is_canonical_krx_short_code(row.symbol) or market not in {'KOSPI', 'KOSDAQ'}
            or row.symbol != getattr(snapshot, 'symbol', None)
            or row.decision_snapshot_id != getattr(snapshot, 'id', None)
            or row.decision_agent_name not in {'signal-decider', 'short-term-decider'}
            or row.decision_agent_name != getattr(snapshot, 'agent_name', None)
            or row.source_market_date != source or getattr(snapshot, 'market_date', None) != source
            or _time(snapshot.created_at) > as_of
            or _time(snapshot.created_at) >= opened or len(dates) != 21
            or not 25 <= (source - date.fromisoformat(dates[0])).days + 1 <= 75
        ):
            raise ValueError('stock_strength_decision_binding_invalid')
        return {'symbol': row.symbol, 'market': market, 'market_date': day.isoformat(),
                'source_market_date': source.isoformat(), 'decision_snapshot_id': str(row.decision_snapshot_id),
                'decision_agent_name': row.decision_agent_name, 'dates': dates,
                'opened': opened, 'closed': closed, 'target_closed': target_closed,
                'session_open_at': opened.isoformat(), 'session_close_at': target_closed.isoformat(),
                'source_session_close_at': closed.isoformat()}

    def _guard(self, binding: dict) -> None:
        if not binding['closed'] <= _time(self.clock()) < binding['opened']:
            raise ValueError('stock_strength_outside_preopen')

    @staticmethod
    def _validate_series(data: dict, expected: dict, binding: dict, as_of: datetime) -> dict:
        if not isinstance(data, dict) or any(data.get(key) != value for key, value in expected.items()):
            raise ValueError('stock_strength_cache_binding_invalid')
        captured = _time(data.get('collected_at'))
        if not binding['closed'] <= captured < binding['opened'] or captured > as_of:
            raise ValueError('stock_strength_cache_capture_invalid')
        values = data.get('closes')
        if (not isinstance(values, list) or len(values) != 21
                or any(not isinstance(value, str) or _positive(value) != value for value in values)
                or data.get('series_sha256') != _sha({key: value for key, value in data.items() if key != 'series_sha256'})):
            raise ValueError('stock_strength_cache_history_invalid')
        return data

    def _read(self, path: Path, expected: dict, binding: dict, as_of: datetime) -> dict | None:
        try:
            with path.open('r', encoding='utf-8') as handle:
                raw = handle.read(65537)
        except FileNotFoundError:
            return None
        if len(raw) > 65536:
            raise ValueError('stock_strength_cache_oversized')
        return self._validate_series(json.loads(raw), expected, binding, as_of)

    def _save(self, path: Path, data: dict, expected: dict, binding: dict) -> dict:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix='.stock-strength-', dir=path.parent)
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as handle:
                json.dump(data, handle, sort_keys=True, separators=(',', ':'))
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(temporary, path)  # Never replace an already completed capture.
            except FileExistsError:
                pass
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            os.unlink(temporary)
        return self._read(path, expected, binding, _time(self.clock()))

    @staticmethod
    def _provider_closes(payload: dict, kind: str, binding: dict) -> list[str]:
        if not isinstance(payload, dict) or str(payload.get('rt_cd')) != '0':
            raise ValueError('stock_strength_provider_unavailable')
        header = payload.get('output1')
        identity_field = 'stck_shrn_iscd' if kind == 'stock' else 'bstp_cls_code'
        expected_identity = binding['symbol'] if kind == 'stock' else '0001' if binding['market'] == 'KOSPI' else '1001'
        if isinstance(header, dict) and header.get(identity_field) not in {None, '', expected_identity}:
            raise ValueError('stock_strength_provider_identity_mismatch')
        rows = payload.get('output2')
        if not isinstance(rows, list) or not rows:
            raise ValueError('stock_strength_provider_history_missing')
        dates, series = binding['dates'], {}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError('stock_strength_provider_row_invalid')
            day = datetime.strptime(str(row.get('stck_bsop_date')), '%Y%m%d').date().isoformat()
            if day > binding['source_market_date'] or day in series:
                raise ValueError('stock_strength_provider_date_invalid')
            if kind == 'stock' and day in dates and (
                str(row.get('mod_yn') or 'N').upper() != 'N'
                or str(row.get('flng_cls_code') or '00') not in {'0', '00'}
                or Decimal(str(row.get('prtt_rate') or '0')) != 0
            ):
                raise ValueError('stock_strength_corporate_action_ambiguous')
            series[day] = _positive(row.get('stck_clpr' if kind == 'stock' else 'bstp_nmix_prpr'))
        if any(day not in series for day in dates):
            raise ValueError('stock_strength_provider_sessions_missing')
        if kind == 'stock':
            bars = extract_kis_final_bars(payload, symbol=binding['symbol'],
                                          start_date=date.fromisoformat(dates[0]),
                                          end_date=date.fromisoformat(dates[-1]))
            if any(str(bars[date.fromisoformat(day)].close_price) != series[day] for day in dates):
                raise ValueError('stock_strength_original_basis_ambiguous')
            # shortcut: obvious discontinuities/flags only; this is not full corporate-action detection.
            if any(abs(Decimal(series[right]) / Decimal(series[left]) - 1) > Decimal('0.35')
                   for left, right in zip(dates, dates[1:])):
                raise ValueError('stock_strength_corporate_action_ambiguous')
        return [series[day] for day in dates]

    async def _load(self, kind: str, binding: dict, key: tuple) -> dict | None:
        expected = {'schema_version': SCHEMA_VERSION, 'source': SOURCE, 'kind': kind,
                    'price_basis': 'original' if kind == 'stock' else 'index_points',
                    'market': binding['market'], 'market_date': binding['market_date'],
                    'source_market_date': binding['source_market_date'], 'dates': binding['dates'],
                    'symbol': binding['symbol'] if kind == 'stock' else None}
        path = self.root / binding['source_market_date'] / f"{binding['market']}-{key[-1]}.json"
        count, _ = self._attempts.get(key, (0, None))
        self._attempts[key] = count + 1, _time(self.clock())
        try:
            cached = await asyncio.to_thread(self._read, path, expected, binding, _time(self.clock()))
            if cached is not None:
                return cached
            async with self._slots:
                self._guard(binding)
                params = {'start_date': binding['dates'][0].replace('-', ''),
                          'end_date': binding['source_market_date'].replace('-', ''),
                          'deadline_guard': lambda: self._guard(binding)}
                if kind == 'stock':
                    request = self.client.fetch_domestic_daily_chart(binding['symbol'], market_code='J', adjusted_price='1', **params)
                else:
                    request = self.client.fetch_market_index_daily_chart(market=binding['market'], **params)
                payload = await asyncio.wait_for(request, min(15, (binding['opened'] - _time(self.clock())).total_seconds()))
                self._guard(binding)
                closes = self._provider_closes(payload, kind, binding)
                data = {**expected, 'collected_at': _time(self.clock()).isoformat(), 'closes': closes}
                data['series_sha256'] = _sha(data)
                return await asyncio.to_thread(self._save, path, data, expected, binding)
        except Exception:
            return None

    def _task(self, kind: str, binding: dict) -> asyncio.Task | None:
        if _time(self.clock()) < binding['closed']:
            return None
        key = binding['source_market_date'], binding['market'], binding['symbol'] if kind == 'stock' else 'index'
        task = self._loads.get(key)
        if task is not None and (not task.done() or not task.cancelled() and task.result() is not None):
            self._loads.move_to_end(key)
            return task
        attempts, attempted_at = self._attempts.get(key, (0, None))
        if attempts >= MAX_ATTEMPTS or attempted_at is not None and _time(self.clock()) - attempted_at < timedelta(seconds=RETRY_SECONDS):
            return None
        if task is None and len(self._loads) >= MAX_KEYS:
            expired = next((old for old, pending in self._loads.items() if pending.done() and old[0] != key[0]), None)
            if expired is None:
                return None
            self._loads.pop(expired)
            self._attempts.pop(expired, None)
        self._loads[key] = asyncio.create_task(self._load(kind, binding, key))
        return self._loads[key]

    async def collect(self, rows: list, snapshots: dict, *, as_of: datetime, wait_seconds: float = WAIT_SECONDS) -> dict[int, dict]:
        started = monotonic()
        selected = []
        for row in rows:
            try:
                binding = self._binding(row, snapshots[row.decision_snapshot_id], _time(as_of))
                selected.append((row.id, binding, self._task('stock', binding), self._task('index', binding)))
            except (ValueError, TypeError, AttributeError, KeyError):
                continue
        tasks = {task for _, _, stock, index in selected for task in (stock, index) if task is not None}
        if tasks:
            await asyncio.wait(tasks, timeout=max(0, min(WAIT_SECONDS, wait_seconds)))
        packets = {}
        cutoff = _time(as_of) + timedelta(seconds=monotonic() - started)
        for row_id, binding, stock, index in selected:
            if any(task is None or not task.done() or task.cancelled() or task.result() is None for task in (stock, index)):
                continue
            stock, index = stock.result(), index.result()
            captured = max(_time(stock['collected_at']), _time(index['collected_at']))
            if captured > cutoff:
                continue
            history = {'dates': list(binding['dates']), 'stock_closes': list(stock['closes']), 'index_closes': list(index['closes'])}
            packets[row_id] = {key: value for key, value in binding.items()
                               if key not in {'dates', 'opened', 'closed', 'target_closed'}}
            packets[row_id].update(schema_version=SCHEMA_VERSION, source=SOURCE, price_basis='original',
                                   collected_at=captured.isoformat(), history=history, history_sha256=_sha(history))
        return packets
