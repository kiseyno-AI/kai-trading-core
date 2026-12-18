from datetime import date, datetime, timedelta
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.core.settings import settings
from app.db_models import DailyPipelineRun, DailyPipelineStageRun, EODCollectionRun
from app.eod.auto_pykrx import AutoPykrxEODScheduler, RecoveryOnlyScheduleDisposition
from app.eod.scope_outcomes import build_exact_symbol_scope_outcome
from app.market.clock import MarketState

FRIDAY = date(2026, 12, 18)
SYMBOLS = ['000660', '005930']


class CompletedNumericRecoveryTests(IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine(
            'sqlite+pysqlite:///:memory:', poolclass=StaticPool,
            connect_args={'check_same_thread': False},
        )
        self.addCleanup(engine.dispose)
        for model in (EODCollectionRun, DailyPipelineRun, DailyPipelineStageRun):
            model.__table__.create(engine)
        self.sessions = sessionmaker(bind=engine)
        self.enterContext(patch('app.repositories.eod_run_repository.session_scope', self.sessions.begin))
        self.enterContext(patch.object(settings, 'eod_auto_pykrx_expired_current_only_admission_enabled', False))
        with self.sessions.begin() as session:
            session.add(EODCollectionRun(
                id=625, market='KRX', source='pykrx', trade_date=FRIDAY,
                trigger='auto_close_scheduler', status='completed', symbols_total=2,
                symbols_succeeded=2, symbols_failed=0,
                started_at=datetime(2026, 12, 18, 20), completed_at=datetime(2026, 12, 18, 21),
                run_metadata={
                    'mode': 'daily_auto',
                    'followup_admission_scope_outcome': build_exact_symbol_scope_outcome(
                        manifest_version='auto_eod_followup_admission_scope_outcomes_v1',
                        selected_symbols=SYMBOLS, successful_symbols=SYMBOLS, retry_debt_symbols=[],
                    ),
                },
            ))

    def persist_recovery(self, stage='fundamentals_daily_refresh', *, attempt=1, skipped=True,
                         safe=True, **overrides):
        started = datetime(2026, 12, 19, 1, attempt)
        with self.sessions.begin() as session:
            run = DailyPipelineRun(
                trigger='auto_eod_followup_resume', market_date=FRIDAY, status='completed',
                started_at=started, completed_at=started + timedelta(seconds=10),
                run_metadata={
                    'entrypoint': 'daily_pipeline_stage_service.run',
                    'reused_eod_collection_run_id': 625, 'point_in_time_recovery': True,
                    'resolved_stages': [stage], 'symbols': SYMBOLS, **overrides,
                },
            )
            session.add(run)
            session.flush()
            summary = {
                'stage': stage, 'market_date': FRIDAY.isoformat(), 'reason': 'point_in_time_recovery_current_only_stage',
                'triggered': False, 'skipped': True, 'safe_skip': safe, 'status': 'skipped',
            } if skipped else {'stage': stage, 'status': 'completed'}
            session.add(DailyPipelineStageRun(
                pipeline_run_id=run.id, market_date=FRIDAY, stage_id=stage,
                status='completed', details={'result_summary': summary},
            ))

    async def schedule(self, *, state='PREOPEN', previous=FRIDAY):
        market = MarketState(
            market='KRX', state=state, is_open=state == 'OPEN', is_trading_day=state != 'WEEKEND',
            server_time=f'{max(date(2026, 12, 21), previous + timedelta(days=1))}T08:00:00+09:00',
            session_open_at=None, session_close_at=None,
            latest_valid_trading_date=previous.isoformat(),
        )
        scheduler = AutoPykrxEODScheduler()
        with (
            patch('app.eod.auto_pykrx.async_get_market_state', return_value=market),
            patch('app.eod.auto_pykrx.async_previous_krx_trading_date',
                  side_effect=lambda day, **_: min(previous, day - timedelta(days=1))),
            patch('app.eod.auto_pykrx.PYKRX_BACKFILL_SERVICE.run_daily_pipeline_if_due',
                  return_value={'triggered': True, 'status': 'completed'}) as run,
        ):
            disposition = await scheduler.schedule_recovery_if_due(expected_market_state=state)
            if scheduler._task:
                await scheduler._task
        return disposition, run

    async def test_monday_preopen_selects_only_exact_friday_lineage(self):
        with self.sessions.begin() as session:
            session.add(EODCollectionRun(
                id=624, market='KRX', source='pykrx', trade_date=FRIDAY - timedelta(days=1),
                trigger='auto_close_scheduler', status='running', run_metadata={'mode': 'daily_auto'},
            ))
        self.persist_recovery()
        disposition, run = await self.schedule()
        self.assertEqual(disposition, RecoveryOnlyScheduleDisposition.DUE_STARTED)
        run.assert_called_once()
        self.assertEqual(run.call_args.kwargs['market_date'], FRIDAY.isoformat())
        self.assertEqual(run.call_args.kwargs['recovery_eod_run_id'], 625)
        self.assertTrue(run.call_args.kwargs['point_in_time_recovery'])

    async def test_newer_success_supersedes_the_preopen_skip(self):
        self.persist_recovery()
        self.persist_recovery(attempt=2, skipped=False)
        _, run = await self.schedule()
        run.assert_not_called()

    async def test_newer_unlinked_manual_success_also_supersedes_the_skip(self):
        self.persist_recovery()
        with self.sessions.begin() as session:
            run = DailyPipelineRun(
                trigger='manual_api_stage', market_date=FRIDAY, status='completed',
                started_at=datetime(2026, 12, 19, 2), completed_at=datetime(2026, 12, 19, 3),
                run_metadata={'entrypoint': 'daily_pipeline_stage_service.run'},
            )
            session.add(run)
            session.flush()
            session.add(DailyPipelineStageRun(
                pipeline_run_id=run.id, market_date=FRIDAY, stage_id='fundamentals_daily_refresh',
                status='completed', details={'result_summary': {'status': 'completed'}},
            ))
        _, dispatched = await self.schedule()
        dispatched.assert_not_called()

    async def test_closed_friday_cannot_rearm_after_the_next_session(self):
        self.persist_recovery()
        monday = date(2026, 12, 21)
        with self.sessions.begin() as session:
            session.add(EODCollectionRun(
                id=626, market='KRX', source='pykrx', trade_date=monday,
                trigger='auto_close_scheduler', status='completed', symbols_total=2,
                symbols_succeeded=2, symbols_failed=0, run_metadata={'mode': 'daily_auto'},
                completed_at=datetime(2026, 12, 21, 23),
            ))
        _, run = await self.schedule(previous=monday)
        run.assert_not_called()

    async def test_unproven_and_nonpreopen_skips_do_not_trigger_recovery(self):
        for attempt, override in enumerate((
            {'safe': False}, {'point_in_time_recovery': False},
            {'symbols': ['005930']}, {'eod_collection_run_id': 626},
            {'stage': 'intraday_snapshots'},
        ), 1):
            self.persist_recovery(attempt=attempt, **override)
            _, run = await self.schedule()
            run.assert_not_called()

    async def test_preopen_is_not_a_retry_budget_extension(self):
        for attempt in range(1, 6):
            self.persist_recovery(attempt=attempt)
        _, run = await self.schedule()
        run.assert_not_called()

    async def test_no_dispatch_during_open_or_weekend(self):
        self.persist_recovery()
        for state in ('OPEN', 'WEEKEND'):
            _, run = await self.schedule(state=state)
            run.assert_not_called()
