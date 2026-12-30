from datetime import datetime, timedelta
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest

from app.market.held_price_basis import inspect_held_price_basis

KST = ZoneInfo('Asia/Seoul')
NOW = datetime(2026, 12, 30, 9, 3, tzinfo=KST)
PRIOR = NOW.date() - timedelta(days=1)


def evidence():
    return {
        'plan_id': 19454, 'outcome_id': 7412, 'symbol': '448900', 'isin': 'KR7448900001',
        'acquired': NOW - timedelta(days=13), 'calendar_at': NOW - timedelta(minutes=10),
        'close_price': 89900, 'risk_id': None, 'risk_at': None, 'snapshot': None,
        'notices': [{'receipt': '20261229900907', 'corp': '00765897', 'day': str(PRIOR),
                     'title': '권리락              (무상증자)', 'remark': '코'}],
    }


def trade():
    return {
        'symbol': '448900', 'source': 'H0STCNT0', 'observed_at': NOW - timedelta(seconds=1),
        'received_at': NOW, 'price': 34500, 'halted': False,
    }


def check(row, tick=None, *, now=NOW):
    db = Mock()
    db.execute.return_value.mappings.return_value.all.return_value = [row]
    result = inspect_held_price_basis(db, as_of=now, held_plan_ids=[19454], trades=[tick] if tick else [])
    assert result['advisory_only'] is True
    assert len(result['items']) == 1
    return result['items'][0]


def test_held_bonus_issue_and_fresh_trade_warn_before_eod_without_inventing_a_ratio():
    item = check(evidence(), trade())
    assert item['status'] == 'possible_reference_break'
    assert item['plan_id'] == 19454 and item['outcome_id'] == 7412
    assert item['receipt_ids'] == ['20261229900907']
    assert item['prior_close'] == 89900 and item['trade_price'] == 34500
    assert item['official_reference'] is None
    assert not {'ratio', 'quantity', 'account', 'stop_price', 'order'} & item.keys()


def with_reference():
    return {
        **evidence(), 'risk_id': 42, 'risk_at': NOW,
        'snapshot': {
            'feature_version': 'kis_quote2_snapshot_v1', 'market_code': 'J',
            'source_endpoint': 'inquire-price-2',
            'raw': {'stck_sdpr': '30000', 'stck_prdy_clpr': '89900',
                    'stck_shrn_iscd': '448900', 'stck_bsop_date': '20261230'},
        },
    }


def test_changed_official_reference_keeps_original_notice_and_risk_id_with_no_scaling():
    row = with_reference()
    item = check(row)
    assert item['status'] == 'reference_changed'
    assert item['official_reference'] == 30000 and item['risk_id'] == 42
    row['snapshot']['raw']['stck_sdpr'] = '89900'
    assert check(row, trade())['status'] == 'reference_unchanged'


@pytest.mark.parametrize(('field', 'wrong'), [
    ('stck_shrn_iscd', '005930'), ('stck_bsop_date', '20261229'), ('stck_prdy_clpr', '30000'),
    ('stck_sdpr', '0'), ('stck_sdpr', '-30000'), ('stck_sdpr', '3e4'),
])
def test_mismatched_quote_does_not_certify_a_change(field, wrong):
    row = with_reference()
    row['snapshot']['raw'][field] = wrong
    assert check(row)['status'] == 'awaiting_reference'


@pytest.mark.parametrize('title', ['주요사항보고서(무상증자결정)', '주식분할결정', '임시주주총회결과',
                                   '[정정]권리락(무상증자)', '권리락취소'])
def test_declaration_alone_and_retracted_notices_never_confirm_a_break(title):
    row = evidence()
    row['notices'][0]['title'] = title
    assert check(row, trade())['status'] == 'no_verified_change'


@pytest.mark.parametrize('change', [
    {'source': 'rest'}, {'price': 87000}, {'price': 0}, {'halted': True}, {'symbol': '005930'},
    {'received_at': NOW + timedelta(seconds=1)}, {'observed_at': NOW - timedelta(seconds=31)},
    {'observed_at': NOW.replace(tzinfo=None)},
])
def test_notice_needs_current_regular_trade_or_authoritative_reference(change):
    assert check(evidence(), {**trade(), **change})['status'] == 'awaiting_reference'


def test_skip_unlinked_positions_old_basis_and_stale_calendar():
    row = with_reference()
    assert check({**row, 'acquired': NOW})['status'] == 'unverified_holding'
    assert check({**row, 'calendar_at': NOW - timedelta(days=1)})['status'] == 'calendar_unverified'
    assert check({**row, 'calendar_at': None})['status'] == 'calendar_unverified'
    assert check({**row, 'risk_at': NOW - timedelta(days=1)})['status'] == 'awaiting_reference'
    assert check({**row, 'close_price': None}, trade())['status'] == 'awaiting_reference'
    assert check({**row, 'plan_id': 111}, trade())['status'] == 'unverified_holding'


def test_delayed_january_open_and_prior_krx_session():
    now = datetime(2027, 1, 4, 9, 3, tzinfo=KST)
    row = evidence()
    row['calendar_at'] = now
    row['notices'][0].update(day='2026-12-30', receipt='20261230900907', title='주식분할')
    stamp = {**trade(), 'observed_at': now, 'received_at': now}
    pending = check(row, stamp, now=now)
    assert pending['previous_session'] == '2026-12-30'
    assert pending['status'] == 'awaiting_reference'
    now = now.replace(hour=10)
    stamp.update(observed_at=now, received_at=now)
    assert check(row, stamp, now=now)['status'] == 'possible_reference_break'


@pytest.mark.parametrize('keys', [[1, 1], [0], [True], list(range(1, 66))])
def test_invalid_or_unbounded_requests_do_no_work(keys):
    db = Mock()
    with pytest.raises(ValueError):
        inspect_held_price_basis(db, as_of=NOW, held_plan_ids=keys)
    db.execute.assert_not_called()


def test_closed_day_and_empty_holds_do_not_touch_db():
    db = Mock()
    assert not inspect_held_price_basis(db, as_of=NOW, held_plan_ids=[])['items']
    assert not inspect_held_price_basis(db, as_of=NOW + timedelta(days=1), held_plan_ids=[19454])['items']
    db.execute.assert_not_called()


@pytest.mark.parametrize('field', ['stck_shrn_iscd', 'stck_bsop_date'])
def test_quote_must_identify_the_symbol_and_session(field):
    row = with_reference()
    del row['snapshot']['raw'][field]
    assert check(row)['status'] == 'awaiting_reference'


def test_prior_price_compared_numerically_and_changed_reference_without_notice_is_unexplained():
    from decimal import Decimal

    row = {**with_reference(), 'close_price': Decimal('89900.00')}
    assert check(row)['status'] == 'reference_changed'
    row['notices'] = []
    assert check(row)['status'] == 'reference_changed_unexplained'
    row['close_price'] = Decimal('89900.50')
    assert check(row)['official_reference'] is None


def test_duplicate_join_isolated_to_that_holding():
    db = Mock()
    row = evidence()
    db.execute.return_value.mappings.return_value.all.return_value = [row, row, {**row, 'plan_id': 123}]
    report = inspect_held_price_basis(db, as_of=NOW, held_plan_ids=[19454, 123], trades=[trade()])
    assert [item['status'] for item in report['items']] == ['unverified_holding', 'possible_reference_break']


def test_postgres_retains_positive_live_lifecycles_and_isolates_duplicates():
    from app.db import isolated_engine

    with isolated_engine.connect() as db:
        for table in (
            'signal_decider_execution_plan_items', 'signal_decider_actual_execution_outcomes', 'symbols',
            'daily_price_bars', 'daily_market_risk_snapshots', 'krx_calendar_days', 'dart_disclosure_events',
        ):
            db.exec_driver_sql(f'CREATE TEMP TABLE {table} ON COMMIT DROP AS SELECT * FROM public.{table} WITH NO DATA')
        db.exec_driver_sql("""
            INSERT INTO symbols (id, symbol, standard_code, is_active, market)
            VALUES (1,'448900','KR7448900001',true,'KOSDAQ')
        """)
        db.exec_driver_sql("""
            INSERT INTO krx_calendar_days (calendar_date, is_open, source, fetched_at)
            VALUES ('2026-12-30',true,'kis_chk_holiday','2026-12-30 08:00+09')
        """)
        db.exec_driver_sql("""
            INSERT INTO daily_price_bars (symbol_id, trade_date, source, captured_at, volume, close_price)
            VALUES (1,'2026-12-29','pykrx','2026-12-29 20:00+09',500,89900)
        """)
        db.exec_driver_sql("""
            INSERT INTO dart_disclosure_events
                (id, stock_code, rcept_no, corp_code, receipt_date, report_nm, created_at, updated_at)
            VALUES (1,'448900','20261229900907','00765897','2026-12-29','권리락 (무상증자)',
                    '2026-12-30 08:09+09','2026-12-30 08:09+09')
        """)
        db.exec_driver_sql("""
            INSERT INTO signal_decider_execution_plan_items
                (id, decision_snapshot_id, symbol, account_reference, broker_name, planned_side, created_at)
            SELECT i,i,'448900','test','kis','buy','2026-12-17 09:00+09' FROM generate_series(1,8) AS i
        """)
        db.exec_driver_sql("""
            INSERT INTO signal_decider_actual_execution_outcomes
                (id, entry_plan_item_id, decision_snapshot_id, symbol, account_reference, broker_name,
                 entry_side, lifecycle_status, open_quantity, entry_filled_at, computed_at, updated_at, created_at)
            SELECT 100+i,i,i,'448900','test','kis','buy',state,qty,'2026-12-17 10:00+09',
                   '2026-12-17 15:30+09','2026-12-17 15:30+09','2026-12-17 15:30+09'
            FROM (VALUES (1,'open',1),(2,'partially_open',1),(3,'exit_submitted',1),
                         (4,'partially_closed',1),(5,'closed',1),(6,'open',0),(7,'entry_submitted',1),
                         (8,'open',1)) AS evidence(i,state,qty)
        """)
        db.exec_driver_sql("""
            INSERT INTO signal_decider_actual_execution_outcomes
            SELECT * FROM signal_decider_actual_execution_outcomes WHERE entry_plan_item_id=1
        """)
        report = inspect_held_price_basis(db, as_of=NOW, held_plan_ids=list(range(1, 9)), trades=[trade()])
        uncertain = 'unverified_holding'
        warn = 'possible_reference_break'
        assert [r['status'] for r in report['items']] == [
            uncertain, warn, warn, warn, uncertain, uncertain, uncertain, warn,
        ]
        assert report['items'][1]['receipt_ids'] == ['20261229900907']
