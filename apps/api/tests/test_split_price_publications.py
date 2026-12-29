from contextlib import nullcontext
from datetime import UTC, date, datetime

import pytest

from app import db_models as models
from app.db import SessionLocal
from app.market.price_basis import SECTOR_RESET_SOURCE
from app.repositories import split_price_publications as publications
from app.signals.market_risk_evaluators import (
    build_market_risk_filter_result_from_snapshot,
)
from app.signals.market_risk_snapshot import build_market_risk_snapshot

DAY = date(2037, 1, 8)
AT = datetime(2037, 1, 8, 12, tzinfo=UTC)


def _seed(db, code, volume, *, dormant=False):
    stock = models.Symbol(symbol=code, name_ko=code, market='KOSPI')
    run = models.EODCollectionRun(
        trade_date=DAY,
        started_at=AT,
        source='pykrx',
        status='completed_with_errors',
        run_metadata={'turnover_unpaired_by_date': {str(DAY): {code: volume}}},
    )
    db.add_all([stock, run])
    db.flush()
    common = {'symbol_id': stock.id, 'eod_run_id': run.id, 'captured_at': AT}
    prices = {
        'open_price': 100 if volume else 0,
        'high_price': 101 if volume else 0,
        'low_price': 99 if volume else 0,
        'close_price': 100,
        'volume': volume,
        'turnover': 0,
    }
    bar = models.DailyPriceBar(**common, trade_date=DAY, source='pykrx', **prices)
    fields = dict(common, market_date=DAY)
    context = dict(
        prices,
        trade_date=str(DAY),
        captured_at=AT.isoformat(),
        source=SECTOR_RESET_SOURCE if volume else 'pykrx',
    )
    price = models.DailyPriceContext(**fields, context_payload=context)
    identity = {'symbol': code, 'market_date': str(DAY)}
    signal = dict(
        identity,
        close_price=100,
        source='pykrx',
        volume={'current': volume},
        price_bar_context=context,
    )
    technical = models.DailyTechnicalSnapshot(**fields, close_price=100, volume=volume, signal_payload=signal)
    db.add_all([bar, price, technical])
    db.flush()
    action = models.DailyActionSummary(
        **fields,
        technical_snapshot_id=technical.id,
        action_label='hold',
        reasons=[],
        summary_payload=identity,
    )
    snapshot = build_market_risk_snapshot(
        **identity,
        eod_run_id=run.id,
        quote_response={'output': {
            'stck_prpr': '100',
            'trht_yn': 'N' if volume else 'Y',
            'vi_cls_code': 'N' if volume else '',
        }},
    )
    result = build_market_risk_filter_result_from_snapshot(
        dict(snapshot, captured_at=AT.isoformat(), no_recent_trading=dormant),
        eod_run_id=run.id,
        source='kis_market_risk_v1',
    )
    risk = models.DailyMarketRiskSnapshot(
        **fields,
        **result['_snapshot_fields'],
        snapshot_payload=snapshot['snapshot_payload'],
    )
    decision = models.DailyMarketRiskFilterResult(
        **fields,
        **result['_snapshot_fields'],
        filter_payload=result['filter_payload'],
        passed_filter=result['passed_filter'],
        watchlist_flagged=result['watchlist_flagged'],
        risk_state=result['risk_state'],
    )
    db.add_all([action, risk, decision])
    db.flush()
    return run.id, (bar, price, technical, action, risk, decision, run)


@pytest.fixture
def split(monkeypatch):
    with SessionLocal() as db:
        # An actual halt, an unknown VI watch and a separate historical dormancy block are valid.
        first, _ = _seed(db, '991231', 0, dormant=True)
        second, rows = _seed(db, '991232', 10)
        monkeypatch.setattr(publications, 'session_scope', lambda **kw: nullcontext(db))
        yield db, {'991231': first, '991232': second}, rows


def test_match_requires_the_original_owner_for_every_publication(split):
    _, owners, _ = split
    assert publications.split_price_publications_match(
        market_date=str(DAY), owners=owners, positive_volume={'991232'}
    )
    swapped = dict(zip(owners, reversed(owners.values())))
    assert not publications.split_price_publications_match(
        market_date=str(DAY), owners=swapped, positive_volume={'991232'}
    )


@pytest.mark.parametrize(
    'defect',
    [
        'stale_context',
        'wrong_action',
        'missing_snapshot',
        'stale_source',
        'wrong_volume_scope',
        'contradictory_filter',
        'unreported_raw_halt',
        'passed_halt',
        'missing_single_price_block',
        'dormant_despite_trading',
        'stale_warning_name',
        'wrong_risk_state',
        'wrong_vi_status',
        'stale_snapshot',
        'unverified_zero_cash',
        'replaced_technical',
        'dart_already_started',
    ],
)
def test_split_proof_fails_closed_when_existing_publications_disagree(split, defect):
    db, owners, (_, price, technical, action, risk, decision, run) = split
    active = {'991232'}
    if defect == 'stale_context':
        price.context_payload = {**price.context_payload, 'close_price': 98}
    elif defect == 'wrong_action':
        action.technical_snapshot_id = None
    elif defect == 'missing_snapshot':
        db.delete(risk)
    elif defect == 'stale_source':
        decision.filter_payload = {
            **decision.filter_payload,
            'snapshot_market_date': '2037-01-07',
        }
    elif defect == 'contradictory_filter':
        decision.passed_filter = not decision.passed_filter
    elif defect in {'unreported_raw_halt', 'passed_halt', 'missing_single_price_block'}:
        flag = 'low_current_yn' if defect == 'missing_single_price_block' else 'trht_yn'
        risk.snapshot_payload = {
            **risk.snapshot_payload,
            'raw': {**risk.snapshot_payload['raw'], flag: 'Y'},
        }
        if defect == 'passed_halt':
            risk.is_trade_halted = decision.is_trade_halted = True
    elif defect == 'dormant_despite_trading':
        decision.passed_filter = False
        decision.risk_state = 'fail'
        decision.filter_payload = {**decision.filter_payload, 'blocking_reasons': ['no_recent_trading']}
    elif defect == 'stale_warning_name':
        risk.market_warning_name = decision.market_warning_name = 'stale'
    elif defect == 'wrong_risk_state':
        decision.risk_state = 'fail'
    elif defect == 'wrong_vi_status':
        decision.filter_payload = {**decision.filter_payload, 'vi_evidence_status': 'active'}
    elif defect == 'stale_snapshot':
        risk.captured_at = AT.replace(day=7)
        decision.filter_payload = {**decision.filter_payload, 'snapshot_captured_at': risk.captured_at.isoformat()}
    elif defect == 'wrong_volume_scope':
        active.add('991231')
    elif defect == 'unverified_zero_cash':
        run.run_metadata = {}
    elif defect == 'replaced_technical':
        technical.eod_run_id = owners['991231']
    elif defect == 'dart_already_started':
        db.add(models.DartFundamentalsRefreshRun(market_date=DAY))
    db.flush()
    assert not publications.split_price_publications_match(
        market_date=str(DAY), owners=owners, positive_volume=active
    )
