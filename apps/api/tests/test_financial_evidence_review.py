from datetime import UTC, date, datetime

from app.analytics.financial_evidence_review import audit_summary, decision_cutoff

DAY = date(2026, 11, 16)


def test_distinguish_raw_flags_from_verified_evidence():
    summary = {
        'symbol': '005930',
        'market_date': str(DAY),
        'response_contract_valid': True,
        'risk_flags': [
            'low_earnings_quality: no evidence',
            'cash_flow_missing: not shown',
        ],
        'details': {'house_view': {'earnings_quality': 'unverified'}},
    }
    context = {
        'fundamentals': {
            'latest_snapshot': {
                'filing': {
                    'receipt_date': None,
                    'rcept_no': 'db-005930-2025-11011-CFS',
                },
                'highlights': {
                    'operating_cash_flow': {'current_amount': 0},
                    'net_income': {'current_amount': 100},
                },
            }
        }
    }
    audit = audit_summary(summary, context, '005930', DAY)
    assert audit['recorded_warning'] is True
    assert audit['quality'] == 'unverified'
    assert audit['amounts_present'] and audit['undated_backfill']
    assert audit['cash_flow_missing']
    summary['details'] = {}
    summary['risk_flags'] = []
    assert audit_summary(summary, {}, '005930', DAY)['quality'] == 'absent'


def test_missing_or_late_source_cutoff_cannot_admit_current_filings():
    created = datetime(2026, 11, 16, 18, tzinfo=UTC)
    assert decision_cutoff({}, created, DAY) is None
    for value in ('invalid', '2026-11-16T05:00:00', '2026-11-16T19:00:00Z'):
        assert decision_cutoff({'knowledge_cutoff_at': value}, created, DAY) is None
    assert decision_cutoff({'knowledge_cutoff_at': '2026-11-16T16:30:00Z'}, created, DAY).hour == 16
