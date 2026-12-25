from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

from app.brokers.kis.provider import kis_client
from app.core.settings import settings
from app.eod.finality import validate_finalized_krx_write_date
from app.eod.sink import snapshot_sink
from app.eod.state import job_state
from app.eod.universe import UniverseSymbol, universe_service
from app.market_data_store import (
    advisory_eod_collection_lock,
    complete_eod_collection_run,
    create_eod_collection_run,
)
from app.market.clock import KST, async_get_market_state
from app.market.daily_bar import daily_bar_integer


@dataclass
class EODSnapshot:
    symbol: str
    market: str
    business_date: str
    open_price: int
    high_price: int
    low_price: int
    close_price: int
    volume: int
    turnover: int
    source: str = 'kis'
    persisted: bool = False

    def to_dict(self) -> dict:
        return self.__dict__.copy()


class EODService:
    batch_size = 50
    batch_pause_seconds = 0.2

    async def capture_if_due(self, now: Optional[datetime] = None, *, trigger: str = 'manual') -> dict:
        market = await async_get_market_state(now)
        market_date = market.server_time[:10]

        if market.state != 'CLOSED':
            return {
                'triggered': False,
                'reason': f'market_not_closed:{market.state}',
                'market_date': market_date,
                'job': job_state.snapshot(),
            }

        if not market.session_close_at:
            return {
                'triggered': False,
                'reason': 'missing_session_close',
                'market_date': market_date,
                'job': job_state.snapshot(),
            }
        server_time = datetime.fromisoformat(market.server_time)
        eligible_at = datetime.fromisoformat(market.session_close_at) + timedelta(
            minutes=settings.eod_auto_pykrx_after_close_minutes
        )
        if server_time < eligible_at:
            return {
                'triggered': False,
                'reason': f'waiting_until:{eligible_at.isoformat()}',
                'market_date': market_date,
                'job': job_state.snapshot(),
            }

        if job_state.last_market_date == market_date and job_state.last_status == 'completed':
            return {
                'triggered': False,
                'reason': 'already_completed',
                'market_date': market_date,
                'job': job_state.snapshot(),
            }

        return await self.capture_market_date(
            market_date,
            trigger=trigger,
            now=server_time,
        )

    async def capture_market_date(
        self,
        market_date: str,
        *,
        trigger: str = 'manual',
        now: datetime | None = None,
    ) -> dict:
        now_kst = now.astimezone(KST) if now is not None else datetime.now(KST)
        validate_finalized_krx_write_date(
            market_date,
            now=now_kst,
            operation='KIS EOD capture',
        )
        with advisory_eod_collection_lock(
            market='KRX',
            trade_date=market_date,
            source='daily_price_bars',
        ) as lock_acquired:
            if not lock_acquired:
                raise RuntimeError(
                    f'KIS EOD collection lock is already held for {market_date}'
                )
            return await self._capture_market_date_locked(
                market_date,
                trigger=trigger,
            )

    async def _capture_market_date_locked(
        self,
        market_date: str,
        *,
        trigger: str,
    ) -> dict:
        symbols = list(universe_service.iter_symbols())
        job_state.start(market_date=market_date, symbols_total=len(symbols))
        items: list[dict] = []
        run_id: int | None = None

        try:
            run_id = create_eod_collection_run(
                market='KRX',
                trade_date=market_date,
                symbols_total=len(symbols),
                trigger=trigger,
            )
            for offset in range(0, len(symbols), self.batch_size):
                batch = symbols[offset: offset + self.batch_size]
                for item in batch:
                    try:
                        snapshot = await self.fetch_symbol_eod(item=item, market_date=market_date)
                        payload = snapshot.to_dict()
                        items.append(payload)
                        self.persist_snapshot(payload, run_id=run_id)
                        job_state.mark_success()
                    except Exception:
                        job_state.mark_failure(item.symbol)
                if offset + self.batch_size < len(symbols):
                    await asyncio.sleep(self.batch_pause_seconds)
        except Exception as exc:
            job_state.fail(exc)
            if run_id is not None:
                complete_eod_collection_run(
                    run_id,
                    status='failed',
                    symbols_succeeded=job_state.symbols_succeeded,
                    symbols_failed=job_state.symbols_failed,
                    error_message=str(exc),
                )
            raise

        job_state.complete()
        if run_id is not None:
            complete_eod_collection_run(
                run_id,
                status=job_state.last_status,
                symbols_succeeded=job_state.symbols_succeeded,
                symbols_failed=job_state.symbols_failed,
            )
        return {
            'triggered': True,
            'market_date': market_date,
            'items': items,
            'job': job_state.snapshot(),
        }

    async def fetch_symbol_eod(self, item: UniverseSymbol, market_date: str) -> EODSnapshot:
        raw = await kis_client.fetch_domestic_daily_chart(
            symbol=item.symbol,
            market_code=item.market,
            start_date=market_date.replace('-', ''),
            end_date=market_date.replace('-', ''),
            adjusted_price='1',
        )
        output = raw.get('output2', []) if isinstance(raw, dict) else []
        latest = next(
            (
                row for row in output
                if isinstance(row, dict)
                and str(row.get('stck_bsop_date') or '').strip() == market_date.replace('-', '')
            ),
            None,
        )
        if latest is None:
            raise ValueError(f'KIS daily chart has no row for {item.symbol} on {market_date}')
        return EODSnapshot(
            symbol=item.symbol,
            market=item.market,
            business_date=market_date,
            open_price=daily_bar_integer(latest.get('stck_oprc')),
            high_price=daily_bar_integer(latest.get('stck_hgpr')),
            low_price=daily_bar_integer(latest.get('stck_lwpr')),
            close_price=daily_bar_integer(latest.get('stck_clpr')),
            volume=daily_bar_integer(latest.get('acml_vol')),
            turnover=daily_bar_integer(latest.get('acml_tr_pbmn')),
        )

    def persist_snapshot(self, snapshot: dict, *, run_id: int | None = None) -> None:
        snapshot_sink.persist(snapshot, run_id=run_id)


EOD_SERVICE = EODService()
