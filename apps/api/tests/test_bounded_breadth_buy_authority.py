from __future__ import annotations

from datetime import date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from app.orders.buy_authority_bridge import build_core_buy_authority_observation
from app.orders.buy_authority_contract import (
    CoreBuyAuthorityObservationV1,
    core_buy_authority_material_fingerprint,
    market_breadth_material_fingerprint,
)
from app.orders.next_open_execution import _current_route_live_market_buy_authority


MARKET_DATE = date(2026, 12, 8)
OBSERVED_AT = '2026-12-08T11:50:00+09:00'


def _snapshot_context(
    *,
    kosdaq_counts: tuple[int, int, int],
    kospi_counts: tuple[int, int, int] = (639, 34, 235),
    observed_at: str = OBSERVED_AT,
) -> dict[str, Any]:
    markets = {}
    for key, expected, counts in (
        ('kospi', 935, kospi_counts),
        ('kosdaq', 1838, kosdaq_counts),
    ):
        up, flat, down = counts
        observed = up + flat + down
        raw = {
            'upper_limit_count': 0,
            'advancers': up,
            'unchanged': flat,
            'decliners': down,
            'lower_limit_count': 0,
        }
        markets[key] = {
            'label': key.upper(),
            'index_code': '0001' if key == 'kospi' else '1001',
            'value': 2700.0,
            'change': 27.0,
            'change_percent': 1.01,
            'open': 2685.0,
            'trading_value': 3_000_000,
            'trading_value_unit': 'million_krw',
            **raw,
            'breadth_raw_buckets': raw.copy(),
            'breadth_completeness': {
                'status': 'bounded',
                'expected_symbol_count': expected,
                'observed_symbol_count': observed,
                'unobserved_symbol_count': expected - observed,
                'coverage_ratio': round(observed / expected, 6),
                'risk_count_basis': 'observed_only',
                'limit_bucket_semantics': 'included_in_direction_counts',
                'verification_basis': (
                    'kis_directional_buckets_with_same_date_completed_master_upper_bound'
                ),
                'master_count_relation': 'upper_bound',
                'expected_universe': {
                    'provider': 'kis_master',
                    'market_date': MARKET_DATE.isoformat(),
                    'completed_at': '2026-12-08T08:00:00+09:00',
                    'symbol_count': expected,
                    'relation_to_observed_count': 'upper_bound',
                    'membership_sha256': 'a' * 64,
                },
            },
            'provider_business_date': MARKET_DATE.isoformat(),
            'provider_session_time': datetime.fromisoformat(observed_at).strftime('%H:%M:%S'),
            'provider_observed_at': observed_at,
            'index_leg': {
                'status': 'ready',
                'observation_source': 'kis_index_intraday_bar',
                'provider_observed_at': observed_at,
            },
        }
    return {
        'source': 'kis_market_snapshot_v1',
        'source_table': 'current_market_snapshot_cache',
        'snapshot_status': 'ready',
        'last_refresh_status': 'success',
        'as_of': observed_at,
        'payload': {'status': 'ready', 'as_of': observed_at, 'markets': markets},
    }


def _observation(
    snapshot: dict[str, Any] | None,
    *,
    server_time: str = '2026-12-08T11:50:20+09:00',
):
    route = _current_route_live_market_buy_authority(
        target_trade_date=MARKET_DATE,
        market_state=SimpleNamespace(
            market='KRX',
            state='OPEN',
            is_trading_day=True,
            server_time=server_time,
        ),
        snapshot_context=snapshot,
    )
    return build_core_buy_authority_observation(
        route_authority=route,
        runtime_mode='live',
        account_reference='KIS:12345678-01',
    )


@pytest.mark.parametrize(
    ('counts', 'expected_action'),
    [
        ((350, 100, 550), 'allow'),
        ((320, 100, 580), 'allow'),
        ((300, 100, 600), 'block_new_buy'),
        ((400, 0, 600), 'block_new_buy'),
    ],
)
def test_current_numbers_alone_determine_market_recovery(
    counts: tuple[int, int, int], expected_action: str,
) -> None:
    def snapshot_at(
        values: tuple[int, int, int], observed_at: str,
    ) -> dict[str, Any]:
        snapshot = _snapshot_context(kosdaq_counts=values, observed_at=observed_at)
        for market in snapshot['payload']['markets'].values():
            up, flat, down = values
            market.update(advancers=up, unchanged=flat, decliners=down)
            market['breadth_raw_buckets'].update(
                advancers=up, unchanged=flat, decliners=down,
            )
            completeness = market['breadth_completeness']
            completeness.update(
                status='verified', expected_symbol_count=1000,
                observed_symbol_count=1000, unobserved_symbol_count=0,
                coverage_ratio=1.0,
            )
            completeness['expected_universe']['symbol_count'] = 1000
        return snapshot

    blocked = _observation(
        snapshot_at((200, 10, 790), OBSERVED_AT), server_time=OBSERVED_AT,
    )
    recovered_at = '2026-12-08T11:50:01+09:00'
    current = _observation(
        snapshot_at(counts, recovered_at), server_time=recovered_at,
    )

    assert blocked.action == 'block_new_buy'
    assert current.action == expected_action
    assert current.authoritative is True
    assert current.source_observed_at == datetime.fromisoformat(recovered_at)
    assert current.observation_id != blocked.observation_id


@pytest.mark.parametrize('session_time', ['14:31:00', '15:00:00', '15:30:00'])
def test_regular_session_normal_breadth_delivers_allow_after_strategy_window(
    session_time: str,
) -> None:
    observed_at = f'2026-12-08T{session_time}+09:00'
    observation = _observation(
        _snapshot_context(kosdaq_counts=(985, 93, 668), observed_at=observed_at),
        server_time=observed_at,
    )

    assert observation.action == 'allow'
    assert observation.authoritative is True
    assert observation.source_observed_at == datetime.fromisoformat(observed_at)
    assert all(item.authoritative for item in observation.market_evidence)
    assert all(item.reason_code == 'market_regime_normal' for item in observation.market_evidence)


def test_observed_declines_above_60_percent_only_block_the_affected_market() -> None:
    # KOSPI 561/909 is severe. KOSDAQ 1035/1745 is weak but below the same threshold.
    observation = _observation(_snapshot_context(
        kospi_counts=(306, 42, 561),
        kosdaq_counts=(629, 81, 1035),
    ))

    assert observation.market_policy == 'observed_only_per_market_v1'
    kospi, kosdaq = observation.market_evidence
    assert (kospi.market, kospi.action, kospi.reason_code) == (
        'KOSPI', 'block_new_buy', 'severe_market_breadth',
    )
    assert (kosdaq.market, kosdaq.action, kosdaq.reason_code) == (
        'KOSDAQ', 'allow', 'weak_market_breadth',
    )


def test_same_time_breadth_correction_changes_authority_identity() -> None:
    before = _observation(_snapshot_context(kosdaq_counts=(650, 100, 996)))
    corrected = _observation(_snapshot_context(kosdaq_counts=(651, 100, 995)))

    assert before.action == corrected.action == 'allow'
    assert before.source_observed_at == corrected.source_observed_at
    assert before.evaluated_at == corrected.evaluated_at
    assert before.observation_id != corrected.observation_id
    assert before.market_evidence[0].breadth_fingerprint == corrected.market_evidence[0].breadth_fingerprint
    assert before.market_evidence[1].breadth_fingerprint != corrected.market_evidence[1].breadth_fingerprint


def test_legacy_observation_fingerprint_survives_optional_breadth_proof() -> None:
    current = _observation(_snapshot_context(kosdaq_counts=(650, 100, 996)))
    legacy = current.model_dump(mode='python')
    legacy.pop('market_policy', None)
    for evidence in legacy['market_evidence']:
        evidence.pop('breadth_fingerprint')
    # Captured from the original v1 encoder before adding numerical evidence.
    expected = '9af8b37ac517033475610faf2450f42389c278ea5889a71e2c530e14b8136a88'
    legacy['material_fingerprint'] = expected
    legacy['observation_id'] = f'buy-authority-v1:{expected}'
    parsed = CoreBuyAuthorityObservationV1.model_validate(legacy)

    assert all(item.breadth_fingerprint is None for item in parsed.market_evidence)
    assert core_buy_authority_material_fingerprint(parsed.model_dump(mode='python')) == expected


@pytest.mark.parametrize('decliners', [668, 669, 670])
def test_bounded_normal_markets_deliver_allow_across_former_95_percent_cliff(
    decliners: int,
) -> None:
    observation = _observation(_snapshot_context(kosdaq_counts=(985, 93, decliners)))

    assert observation.action == 'allow'
    assert observation.authoritative is True
    assert observation.source_status == 'available'
    assert observation.source_observed_at == datetime.fromisoformat(OBSERVED_AT)
    assert all(evidence.action == 'allow' for evidence in observation.market_evidence)
    assert all(evidence.authoritative for evidence in observation.market_evidence)
    assert len(observation.material_fingerprint) == 64


@pytest.mark.parametrize('session_time', ['11:50:00', '15:00:00'])
@pytest.mark.parametrize('basis', ['observed_only', 'unobserved_as_decliners'])
def test_unknown_members_do_not_create_a_severe_decline_in_new_or_cached_proof(
    session_time: str, basis: str,
) -> None:
    # Observed declines are 30.7%. Adding all 838 unknown members would exceed 60%.
    observed_at = f'2026-12-08T{session_time}+09:00'
    snapshot = _snapshot_context(kosdaq_counts=(600, 93, 307), observed_at=observed_at)
    snapshot['payload']['markets']['kosdaq']['breadth_completeness']['risk_count_basis'] = basis
    observation = _observation(snapshot, server_time=observed_at)

    assert observation.action == 'allow'
    assert observation.source_status == 'available'
    kosdaq = next(item for item in observation.market_evidence if item.market == 'KOSDAQ')
    assert kosdaq.authoritative is True
    assert kosdaq.action == 'allow'
    assert kosdaq.reason_code == 'market_regime_normal'
    assert kosdaq.breadth_fingerprint == market_breadth_material_fingerprint(
        market='KOSDAQ', observed_at=datetime.fromisoformat(observed_at),
        breadth={'up_count': 600, 'flat_count': 93, 'down_count': 307, 'market_symbol_count': 1000},
    )


@pytest.mark.parametrize(
    'invalid_proof',
    [
        'missing_digest', 'wrong_master_day', 'future_master', 'stale_quote',
        'wrong_provider_day', 'wrong_unobserved_count', 'wrong_risk_basis',
        'legacy_wrong_unobserved_count', 'legacy_wrong_risk_basis',
        'verified_with_gap', 'verified_missing_unobserved_count', 'too_few_observations',
        'noninteger_directional_count', 'noninteger_master_count',
        'invalid_source', 'invalid_source_table', 'wrong_index',
        'cross_session_quote', 'future_quote', 'missing_index_proof',
    ],
)
@pytest.mark.parametrize('session_time', ['11:50:00', '15:00:00'])
def test_bounded_market_evidence_failures_still_deliver_block(
    invalid_proof: str,
    session_time: str,
) -> None:
    observed_at = datetime.fromisoformat(f'2026-12-08T{session_time}+09:00')
    snapshot = _snapshot_context(
        kosdaq_counts=(985, 93, 668), observed_at=observed_at.isoformat(),
    )
    row = snapshot['payload']['markets']['kosdaq']
    master = row['breadth_completeness']['expected_universe']
    if invalid_proof == 'verified_with_gap':
        row['breadth_completeness']['status'] = 'verified'
    elif invalid_proof == 'verified_missing_unobserved_count':
        proof = row['breadth_completeness']
        proof.update(status='verified', expected_symbol_count=1746, coverage_ratio=1.0)
        master['symbol_count'] = 1746
        proof.pop('unobserved_symbol_count')
    elif invalid_proof == 'too_few_observations':
        snapshot = _snapshot_context(kosdaq_counts=(17, 1, 1), observed_at=observed_at.isoformat())
    elif invalid_proof == 'missing_digest':
        master.pop('membership_sha256')
    elif invalid_proof == 'wrong_master_day':
        master['market_date'] = '2026-12-07'
    elif invalid_proof == 'future_master':
        master['completed_at'] = (observed_at + timedelta(minutes=10)).isoformat()
    elif invalid_proof in {'stale_quote', 'cross_session_quote', 'future_quote'}:
        offset = {
            'stale_quote': -timedelta(minutes=10),
            'cross_session_quote': -timedelta(days=1),
            'future_quote': timedelta(seconds=1),
        }[invalid_proof]
        invalid_at = observed_at + offset
        row['provider_observed_at'] = invalid_at.isoformat()
        row['provider_business_date'] = invalid_at.date().isoformat()
        row['provider_session_time'] = invalid_at.strftime('%H:%M:%S')
        row['index_leg']['provider_observed_at'] = row['provider_observed_at']
    elif invalid_proof == 'wrong_provider_day':
        row['provider_business_date'] = '2026-12-07'
    elif invalid_proof == 'noninteger_directional_count':
        row['advancers'] = row['breadth_raw_buckets']['advancers'] = 985.0
    elif invalid_proof == 'noninteger_master_count':
        row['breadth_completeness']['expected_symbol_count'] = 1838.0
    elif invalid_proof == 'invalid_source':
        snapshot['source'] = 'pykrx'
    elif invalid_proof == 'invalid_source_table':
        snapshot['source_table'] = 'daily_price_bars'
    elif invalid_proof == 'wrong_index':
        row['index_code'] = '0001'
    elif invalid_proof == 'missing_index_proof':
        row['index_leg'].pop('provider_observed_at')
    else:
        proof = row['breadth_completeness']
        if invalid_proof.startswith('legacy_'):
            proof['status'] = 'verified'
            proof.pop('risk_count_basis')
        if invalid_proof.endswith('unobserved_count'):
            proof['unobserved_symbol_count'] = 0
        else:
            proof['risk_count_basis'] = 'unobserved_as_advancers'

    observation = _observation(snapshot, server_time=observed_at.isoformat())

    assert observation.action == 'block_new_buy'
    assert observation.authoritative is False
    assert observation.source_status == 'unavailable'
    kosdaq = next(item for item in observation.market_evidence if item.market == 'KOSDAQ')
    assert kosdaq.action == 'block_new_buy'
    assert kosdaq.authoritative is False
    assert kosdaq.observed_at is None


def test_regular_session_missing_snapshot_delivers_block() -> None:
    observation = _observation(None, server_time='2026-12-08T15:00:00+09:00')

    assert observation.action == 'block_new_buy'
    assert observation.authoritative is False


@pytest.mark.parametrize('session_time', ['08:59:59', '15:30:01'])
def test_open_clock_cannot_authorize_breadth_outside_regular_session(
    session_time: str,
) -> None:
    observed_at = f'2026-12-08T{session_time}+09:00'
    observation = _observation(
        _snapshot_context(kosdaq_counts=(985, 93, 668), observed_at=observed_at),
        server_time=observed_at,
    )

    assert observation.action == 'block_new_buy'
    assert observation.authoritative is False


@pytest.mark.parametrize(('state', 'trading_day'), [('CLOSED', True), ('OPEN', False)])
def test_regular_breadth_cannot_override_closed_or_invalid_calendar(
    state: str,
    trading_day: bool,
) -> None:
    route = _current_route_live_market_buy_authority(
        target_trade_date=MARKET_DATE,
        market_state=SimpleNamespace(
            market='KRX', state=state, is_trading_day=trading_day,
            server_time='2026-12-08T15:00:00+09:00',
        ),
        snapshot_context=_snapshot_context(
            kosdaq_counts=(985, 93, 668), observed_at='2026-12-08T15:00:00+09:00',
        ),
    )

    assert route['applies'] is False
    assert route['action'] == 'block_new_buy'
    assert route['authoritative'] is False
