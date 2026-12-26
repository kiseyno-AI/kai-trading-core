from datetime import UTC, date, datetime

import pytest

from app.analytics.valuation_fx_review import fx_review, valuation_review

DAY = date(2026, 12, 23)
AS_OF = {'day': DAY, 'cutoff': datetime(2026, 12, 24, tzinfo=UTC)}
CAPTURE = '2026-12-23T22:00:00+09:00'


def factors():
    common = {
        'market_date': DAY.isoformat(),
        'captured_at': CAPTURE,
        'freshness_provenance': {'freshness_status': 'fresh'},
    }
    return {
        'value': dict(common, source='value_factor_v1', dividend_yield=5.0),
        'beta': dict(
            common,
            source='beta_v1',
            beta_120d=1.2,
            benchmark_id='KOSPI_EQW',
            is_low_beta_eligible=True,
        ),
    }


def test_trailing_dividend_is_not_a_fixed_forward_yield():
    result = valuation_review(factors(), **AS_OF)
    assert result['status'] == 'available'
    metrics = result['metrics']
    assert metrics['basis'] == 'trailing_d0_proxy'
    assert metrics['benchmark_id'] == 'KOSPI_EQW'
    # At a 9% cost and a 5% trailing yield, D1 grows with g.
    middle = metrics['scenarios'][1]
    assert middle['cost_of_equity_pct'] == 9
    assert middle['implied_growth_pct'] == pytest.approx(3.80952381)


def test_fixed_forward_yield_requires_confirmed_same_day_evidence():
    forward = {
        'source': 'issuer',
        'market_date': DAY.isoformat(),
        'captured_at': CAPTURE,
        'stable_dividends': True,
        'confirmed': True,
        'dividend_yield_pct': 5,
    }
    result = valuation_review(factors(), **AS_OF, rates_pct=((3, 5),), forward=forward)
    assert result['metrics']['basis'] == 'fixed_d1'
    assert result['metrics']['scenarios'][0]['implied_growth_pct'] == 4
    for invalid in (
        {'confirmed': False},
        {'stable_dividends': False},
        {'market_date': '2026-12-22'},
        {'captured_at': AS_OF['cutoff'].isoformat()},
        {'source': ''},
    ):
        assert valuation_review(factors(), **AS_OF, forward=forward | invalid)['status'] == 'unavailable'


@pytest.mark.parametrize(
    'factor, change',
    [
        ('value', {'dividend_yield': 0}),
        ('value', {'dividend_yield': True}),
        ('value', {'captured_at': '2026-12-23T15:29:00+09:00'}),
        ('value', {'freshness_provenance': {'freshness_status': 'stale'}}),
        ('beta', {'market_date': '2026-12-22'}),
        ('beta', {'captured_at': '2026-12-23T23:00:00'}),
        ('beta', {'captured_at': '2026-12-24T09:00:00+09:00'}),
        ('beta', {'beta_120d': float('nan')}),
        ('beta', {'low_beta_classification': 'insufficient_history'}),
    ],
)
def test_ineligible_or_late_factors_are_not_priced(factor, change):
    rows = factors()
    rows[factor].update(change)
    assert valuation_review(rows, **AS_OF)['metrics'] == {}


def series():
    return [
        {
            'series_id': 'DEXKOUS',
            'source': 'fred',
            'status': 'available',
            'source_status': 'available',
            'unit': 'KRW per USD',
            'latest_value': 1300,
            'observation_date': '2026-12-18',
            'freshness': {
                'fetched_at': CAPTURE,
                'freshness_status': 'fresh',
                'stale_after_hours': 72,
            },
        }
    ]


def test_fx_shocks_are_on_won_per_dollar_without_inventing_company_exposure():
    result = fx_review(series(), **AS_OF)
    assert result['status'] == 'available'
    metrics = result['metrics']
    assert metrics['observation_date'] == '2026-12-18'
    assert metrics['net_usd'] is None
    down, up = metrics['scenarios']
    assert down['krw_per_usd'] == 1170
    assert up['krw_per_usd'] == 1430
    assert up['usd_per_krw'] == pytest.approx(1 / 1430)
    assert up['flow_impact_krw'] is None


def test_only_matched_usd_flows_can_determine_company_sensitivity():
    flows = {
        'source': 'note',
        'captured_at': CAPTURE,
        'confirmed': True,
        'receipts_usd': 110,
        'payments_usd': 80,
        'sold_forward_usd': 20,
        'flow_maturity': '2027-01-20',
        'hedge_maturity': '2027-01-20',
    }
    result = fx_review(series(), **AS_OF, flows=flows)
    assert result['metrics']['net_usd'] == 10
    assert [s['flow_impact_krw'] for s in result['metrics']['scenarios']] == [
        -1300,
        1300,
    ]
    for invalid in (
        {'hedge_maturity': '2027-02-20'},
        {'sold_forward_usd': None},
        {'confirmed': False},
        {'captured_at': AS_OF['cutoff'].isoformat()},
        {'payments_usd': -20},
    ):
        quote = fx_review(series(), **AS_OF, flows=flows | invalid)
        assert quote['metrics']['net_usd'] is None
        assert quote['gaps'] == ['invalid_usd_flows']


def test_reject_unknown_quote_units_duplicates_stale_or_future_fx():
    quote = series()[0]
    for invalid in (
        {'latest_value': 0},
        {'unit': 'USD per KRW'},
        {'observation_date': '2026-12-24'},
        {'status': 'stale'},
        {'freshness': quote['freshness'] | {'stale_after_hours': 1}},
        {'freshness': quote['freshness'] | {'fetched_at': AS_OF['cutoff'].isoformat()}},
    ):
        assert fx_review([quote | invalid], **AS_OF)['metrics'] == {}
    assert fx_review([quote, quote], **AS_OF)['metrics'] == {}
    assert fx_review(None, **AS_OF)['metrics'] == {}


def test_market_beta_is_not_a_low_beta_screen():
    evidence = factors()
    evidence['beta'].update(is_low_beta_eligible=False, low_beta_classification='watchlist')
    assert valuation_review(evidence, **AS_OF)['status'] == 'available'
