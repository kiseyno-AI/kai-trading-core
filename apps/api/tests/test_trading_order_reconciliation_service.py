import asyncio
import unittest
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from sqlalchemy import delete

from app.db import engine, session_scope
from app.db_models import BrokerOrder, BrokerOrderEvent, OrderRequest
from app.orders.reconciliation import TradingOrderReconciliationService
from app.orders.store import append_broker_order_event, load_broker_order, upsert_broker_order, upsert_order_request


class TradingOrderReconciliationInspectTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        OrderRequest.__table__.create(bind=engine, checkfirst=True)
        BrokerOrder.__table__.create(bind=engine, checkfirst=True)
        BrokerOrderEvent.__table__.create(bind=engine, checkfirst=True)

    def setUp(self) -> None:
        self.service = TradingOrderReconciliationService()
        self.account_reference = f'KIS:88{uuid4().hex[:6].upper()}-01'
        self.symbol = '005930'

    def tearDown(self) -> None:
        with session_scope() as session:
            session.execute(delete(BrokerOrderEvent).where(BrokerOrderEvent.account_reference == self.account_reference))
            session.execute(delete(BrokerOrder).where(BrokerOrder.account_reference == self.account_reference))
            session.execute(delete(OrderRequest).where(OrderRequest.account_reference == self.account_reference))

    def _seed_order(
        self,
        *,
        client_order_id: str,
        current_status: str,
        last_broker_update_at: str,
        filled_quantity: str = '0',
        remaining_quantity: str = '10',
        average_fill_price: str | None = '70000',
        last_reconcile_status: str | None = None,
        last_reconcile_payload: dict | None = None,
    ) -> None:
        request_row = upsert_order_request(
            {
                'broker_name': 'kis',
                'client_order_id': client_order_id,
                'source': 'api',
                'account_reference': self.account_reference,
                'symbol': self.symbol,
                'side': 'buy',
                'order_type': 'limit',
                'requested_quantity': '10',
                'requested_price': '70000',
                'request_payload': {'source': 'inspect-test'},
                'validation_status': 'valid',
                'submission_status': 'submitted',
            }
        )
        upsert_broker_order(
            {
                'order_request_id': request_row['id'],
                'broker_name': 'kis',
                'broker_order_id': f'BROKER-{client_order_id}',
                'client_order_id': client_order_id,
                'account_reference': self.account_reference,
                'symbol': self.symbol,
                'side': 'buy',
                'order_type': 'limit',
                'requested_quantity': '10',
                'requested_price': '70000',
                'accepted_quantity': '10',
                'accepted_price': '70000',
                'filled_quantity': filled_quantity,
                'remaining_quantity': remaining_quantity,
                'average_fill_price': average_fill_price,
                'current_status': current_status,
                'last_broker_update_at': last_broker_update_at,
                'last_reconciled_at': '2026-04-28T00:30:00+00:00' if last_reconcile_status else None,
                'last_reconcile_status': last_reconcile_status,
                'last_reconcile_trigger': 'manual' if last_reconcile_status else None,
                'last_reconcile_payload': last_reconcile_payload,
                'raw_latest_payload': {'status': current_status},
                'snapshot_payload': {'status': current_status},
            }
        )

    def test_inspect_orders_separates_mismatch_stale_and_missing_fill_detail(self) -> None:
        self._seed_order(
            client_order_id='REPAIRED-1',
            current_status='filled',
            filled_quantity='10',
            remaining_quantity='0',
            average_fill_price='70120',
            last_broker_update_at='2026-04-28T00:20:00+00:00',
            last_reconcile_status='repaired',
            last_reconcile_payload={
                'mismatch_reasons': ['status', 'filled_quantity'],
                'repair_applied': True,
                'missing_fill_detail': False,
                'stale_pending': False,
            },
        )
        self._seed_order(
            client_order_id='STALE-1',
            current_status='submitted',
            filled_quantity='0',
            remaining_quantity='10',
            average_fill_price=None,
            last_broker_update_at='2026-04-27T23:00:00+00:00',
        )
        self._seed_order(
            client_order_id='MISSING-FILL-1',
            current_status='partial_fill',
            filled_quantity='4',
            remaining_quantity='6',
            average_fill_price=None,
            last_broker_update_at='2026-04-28T00:25:00+00:00',
            last_reconcile_status='missing_fill_detail',
            last_reconcile_payload={
                'mismatch_reasons': [],
                'repair_applied': False,
                'missing_fill_detail': True,
                'stale_pending': False,
            },
        )

        result = self.service.inspect_orders(
            account_reference=self.account_reference,
            limit=10,
            stale_after_minutes=15,
        )

        self.assertEqual(result['mismatches']['count'], 1)
        self.assertEqual(result['mismatches']['items'][0]['client_order_id'], 'REPAIRED-1')
        self.assertEqual(result['stale_pending_orders']['count'], 1)
        self.assertEqual(result['stale_pending_orders']['items'][0]['client_order_id'], 'STALE-1')
        self.assertEqual(result['missing_fill_detail_orders']['count'], 1)
        self.assertEqual(result['missing_fill_detail_orders']['items'][0]['client_order_id'], 'MISSING-FILL-1')

    def test_automatic_sweep_ignores_only_proven_fixture_ids_before_batch_limit(self) -> None:
        reconcile = AsyncMock(return_value={'reconcile': {}})
        base = {
            'broker_name': 'kis', 'current_status': 'submitted', 'last_reconcile_status': 'error',
            'account_reference': self.account_reference, 'symbol': self.symbol,
        }
        fixtures = [
            {**base, 'broker_order_id': order_id, 'raw_latest_payload': {'from': marker}}
            for order_id, marker in (
                ('B-BUY-0123456789', 'seed-next-open-entry'),
                ('REJECT-005930', 'fake-intraday-auto-sell-service'),
                ('SELL-005930-1', 'fake-intraday-auto-sell-service'),
            )
        ]
        pending = {**fixtures[-1], 'broker_order_id': '0000000123'}
        unknown = {**base, 'broker_order_id': 'OTHER-ORDER-ID'}
        with (
            patch.object(self.service.order_service, 'reconcile_persisted_order', reconcile),
            patch('app.orders.reconciliation.list_broker_orders', return_value=[*fixtures, pending, unknown]),
        ):
            for trigger in ('periodic', 'reconnect', 'startup', 'manual'):
                with self.subTest(trigger=trigger):
                    reconcile.reset_mock()
                    result = asyncio.run(self.service.reconcile_recent_orders(trigger=trigger, limit=2))
                    self.assertEqual(result['reconciled_count'], 2)
                    self.assertEqual(
                        [call.kwargs['order_row'] for call in reconcile.await_args_list],
                        fixtures[:2] if trigger == 'manual' else [pending, unknown],
                    )

    def test_previously_matched_partial_fill_remains_eligible_for_reconciliation(self) -> None:
        self._seed_order(
            client_order_id='PARTIAL-MATCHED',
            current_status='partial_fill',
            filled_quantity='4',
            remaining_quantity='6',
            average_fill_price='70010',
            last_broker_update_at='2026-04-28T00:25:00+00:00',
            last_reconcile_status='matched',
        )
        reconcile = AsyncMock(return_value={'reconcile': {'repair_applied': False}})
        self.service.order_service = SimpleNamespace(reconcile_persisted_order=reconcile)

        result = asyncio.run(self.service.reconcile_recent_orders(
            account_reference=self.account_reference,
            trigger='periodic',
            include_orders=False,
        ))

        self.assertEqual(result['selected_count'], 1)
        self.assertEqual(result['reconciled_count'], 1)
        reconcile.assert_awaited_once()
        self.assertEqual(reconcile.call_args.kwargs['order_row']['client_order_id'], 'PARTIAL-MATCHED')

    def test_failed_reconciliation_preserves_a_fill_recorded_during_the_inquiry(self) -> None:
        self._seed_order(
            client_order_id='FILL-DURING-INQUIRY',
            current_status='submitted',
            last_broker_update_at='2026-04-28T00:25:00+00:00',
        )

        async def fail_after_fill(*, order_row, **_kwargs):
            append_broker_order_event({
                'account_reference': self.account_reference,
                'client_order_id': order_row['client_order_id'],
                'broker_order_id': order_row['broker_order_id'],
                'event_type': 'fill', 'resulting_status': 'filled',
                'event_occurred_at': '2026-04-28T00:26:00+00:00',
                'cumulative_filled_quantity': '10', 'remaining_quantity': '0',
                'fill_price': '70100', 'average_fill_price': '70100',
                'source': 'ws_notice', 'event_dedup_key': 'fill-during-inquiry',
            })
            raise RuntimeError('mock inquiry timeout')

        self.service.order_service = SimpleNamespace(reconcile_persisted_order=fail_after_fill)
        result = asyncio.run(self.service.reconcile_recent_orders(
            account_reference=self.account_reference,
        ))
        order = load_broker_order(
            account_reference=self.account_reference,
            client_order_id='FILL-DURING-INQUIRY',
        )

        self.assertEqual(result['error_count'], 1)
        self.assertEqual(order['last_reconcile_status'], 'error')
        self.assertEqual(order['current_status'], 'filled')
        self.assertEqual(order['filled_quantity'], Decimal('10'))
        self.assertEqual(order['remaining_quantity'], Decimal('0'))
        self.assertEqual(order['average_fill_price'], Decimal('70100'))
        self.assertEqual(result['orders'][0]['order']['current_status'], 'filled')


if __name__ == '__main__':
    unittest.main()
