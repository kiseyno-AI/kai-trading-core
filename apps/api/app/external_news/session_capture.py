"""An independent, source-only safety net for one KRX evening's stock news."""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, time, timedelta
from pathlib import Path

from sqlalchemy import select

from app.agent_context.eligibility import load_agent_feedback_eligible_symbols
from app.core.settings import settings
from app.db import session_scope
from app.db_models import DailyPipelineRun as Run, DailyPipelineStageRun as Stage
from app.external_news.service import SEOUL_TZ, external_news_service
from app.internal.exact_repair_manifest import checkpoint_file_lock, load_json_mapping, write_checkpoint
from app.market.session import get_krx_exchange_calendar_day
from app.market.symbol_codes import is_canonical_krx_short_code


logger = logging.getLogger(__name__)
DIRECTORY = Path(__file__).resolve().parents[2] / 'var' / 'stock-news'
PREREQUISITES = ('market_risk_filter', 'piotroski_filter', 'composite_factors')
BATCH_SIZE = 50
MAX_ATTEMPTS = 3


def capture_day(market: object, now: datetime) -> date | None:
    """Only the nightly observation window. Never walk backwards through missing days."""
    local = now.astimezone(SEOUL_TZ)
    if local.time() >= time(22, 30):
        if getattr(market, 'state', None) == 'CLOSED' and getattr(market, 'is_trading_day', False):
            return local.date()
    elif local.time() < time(4):
        day = local.date() - timedelta(days=1)
        if get_krx_exchange_calendar_day(day).is_open:
            return day
    return None


def _stage_state(day: date) -> dict[str, str]:
    with session_scope(statement_timeout_ms=5000, lock_timeout_ms=500) as db:
        rows = db.execute(select(
            Stage.stage_id, Stage.status, Run.trigger, Run.run_metadata,
        ).join(Run, Run.id == Stage.pipeline_run_id).where(
            Stage.market_date == day,
            Stage.stage_id.in_((*PREREQUISITES, 'external_news_collect')),
        ).order_by(Stage.id))
        states = {}
        for stage, status, trigger, meta in rows:
            meta = meta or {}
            scoped = any(meta.get(k) for k in ('symbols', 'symbol', 'limit', 'symbol_limit'))
            if stage == 'external_news_collect':
                if status == 'running' or (not scoped and status == 'completed'):
                    return {stage: status}
            elif status == 'completed' and (not scoped or trigger == 'auto_eod_followup_resume'):
                states[stage] = status
        return states


def _previous_targets(day: date) -> list[str]:
    # Only search strings come from the last successful collection. Never
    # transfer article observations, eligibility or authority between dates.
    with session_scope(statement_timeout_ms=5000, lock_timeout_ms=500) as db:
        rows = db.scalars(select(Stage.details).join(Run, Run.id == Stage.pipeline_run_id).where(
            Run.trigger == 'auto_close_scheduler',
            Stage.market_date < day, Stage.market_date >= day - timedelta(days=7),
            Stage.stage_id == 'external_news_collect', Stage.status == 'completed',
            Stage.succeeded > 0,
        ).order_by(Stage.market_date.desc(), Stage.id.desc()))
        for details in rows:
            summary = (details or {}).get('result_summary') or {}
            targets = summary.get('eligible_symbols')
            if isinstance(targets, list) and targets and all(map(is_canonical_krx_short_code, targets)):
                return targets
    return []


def capture_stock_news(day: date, *, directory: Path = DIRECTORY) -> dict:
    """Run in a background thread, without holding DB sessions over HTTP."""
    path = directory / f'{day}.json'
    with checkpoint_file_lock(path) as acquired:
        if not acquired or not external_news_service.provider_status()['enabled']:
            return {'status': 'skipped'}
        stages = _stage_state(day)
        if stages.get('external_news_collect') in ('running', 'completed'):
            return {'status': 'normal_collection'}
        receipt = load_json_mapping(path, label='stock news') if path.exists() else {}
        if receipt and receipt.get('date') != day.isoformat():
            raise ValueError('Stock news checkpoint date mismatch')
        current = all(stages.get(stage) == 'completed' for stage in PREREQUISITES)
        scope = 'session_candidates' if current else 'previous_candidates'
        if receipt.get('scope') == 'session_candidates' and not current:
            return {'status': 'waiting', 'scope': 'session_candidates'}
        if receipt.get('scope') != scope:
            targets = (load_agent_feedback_eligible_symbols(market_date=day)
                       if current else _previous_targets(day))
            if not targets:
                return {'status': 'no_targets', 'scope': scope}
            # Same-day successful observations survive the provisional pass.
            # Failures there must not exhaust the confirmed session's budget.
            receipt.update(
                date=day.isoformat(), scope=scope, targets=list(dict.fromkeys(targets)),
                attempts={}, circuit_failures=0,
            )
            write_checkpoint(path, receipt)
        done = set(receipt.get('observed', []))
        attempts = receipt.setdefault('attempts', {})
        pending = [s for s in receipt['targets'] if s not in done and attempts.get(s, 0) < MAX_ATTEMPTS]
        if not pending:
            missing = len(set(receipt['targets']) - done)
            return {'status': 'exhausted' if missing else 'settled', 'scope': scope, 'remaining': missing}
        if receipt.get('circuit_failures', 0) >= MAX_ATTEMPTS:
            return {'status': 'circuit_open', 'scope': scope}
        batch = pending[:BATCH_SIZE]

        def checkpoint(symbol: str, *, observed: bool) -> None:
            if symbol not in batch:
                raise ValueError('Unexpected stock news response symbol')
            if observed:
                done.add(symbol)
                receipt['observed'] = sorted(done)
            else:
                attempts[symbol] = attempts.get(symbol, 0) + 1
            write_checkpoint(path, receipt)

        result = asyncio.run(external_news_service.collect_for_symbols(
            symbols=batch, display=settings.external_news_default_display, published_on=day,
            checkpoint=checkpoint,
        ))
        for item in result.get('items', []):
            symbol = item['symbol']
            if symbol not in batch:
                raise ValueError('Unexpected stock news response symbol')
            if item['status'] == 'ok':
                done.add(symbol)
        receipt['circuit_failures'] = (
            receipt.get('circuit_failures', 0) + 1
            if result.get('summary', {}).get('provider_circuit_open') else 0
        )
        receipt['observed'] = sorted(done)
        receipt['updated_at'] = datetime.now(SEOUL_TZ).isoformat()
        write_checkpoint(path, receipt)
        missing = len(set(receipt['targets']) - done)
        logger.info('Stock news %s scope=%s requested=%s remaining=%s', day, scope, len(batch), missing)
        return {'scope': scope, 'status': 'partial' if missing else 'observed', 'remaining': missing}
