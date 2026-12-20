import sqlite3
from contextlib import closing
from datetime import datetime
from io import StringIO

import pytest

from app.krx_archive.analyst_evidence import annual_panel, main
from app.krx_archive.supplements import as_of, import_supplements

CUTOFF = datetime.fromisoformat('2026-12-20T09:00:00+09:00')
HEADER = 'broker,reference,published_on,seen_at,symbol,corp_code,period_end,scope,metric,amount_krw\n'


def fact(broker, amount, day='2026-12-01', seen='2026-12-20T08:00:00+09:00'):
    return (f'{broker},https://{broker}.example/{day},{day},{seen},005930,00126380,'
            f'2026-12-31,CFS,revenue,{amount}\n')


def test_panel_keeps_latest_per_broker_and_only_becomes_known_at_observation():
    facts = fact('a', 100) + fact('b', 400) + fact('a', 200, '2026-12-10')
    assert list(annual_panel(StringIO(HEADER + facts), CUTOFF)) == [
        ('005930', '00126380:CFS:11011:revenue', '2026-12-31', '300', 'KRW',
         '2026-12-20T09:00:00+09:00', 'sample-median:a+b')
    ]


def test_duplicate_broker_stale_late_and_finished_year_do_not_increase_coverage():
    first = fact('a', 1)
    for other in (
        first, fact('b', 2, '2026-09-20'),
        fact('b', 2, seen='2026-12-20T00:00:01Z'),
        fact('b', 2).replace('2026-12-31', '2025-12-31'),
    ):
        assert list(annual_panel(StringIO(HEADER + first + other), CUTOFF)) == []
    assert list(annual_panel(StringIO(HEADER + (first + fact('b', 2)).replace(
        '2026-12-31', '2025-12-31')), CUTOFF)) == []


@pytest.mark.parametrize('bad', [
    fact('b', 'NaN'), fact('b', '100.0'), fact('b', 2).replace('CFS', 'OFS'),
    fact('b', 2).replace('revenue', 'EPS'), fact('b', 2).replace('005930', 'ABC'),
    fact('b', 2).replace('00126380', '0012638x'), fact('b', 2).replace('12-31', '06-30'),
    fact('b', 2, day='2026-12-21'), fact('B', 2), fact('b', 2).replace('https://', 'file://'),
    fact('b', 2).replace('b.example', 'a.example'), fact('a', 2), fact('b', 2).rstrip() + ',extra\n',
])
def test_conflicting_or_incompatible_evidence_is_rejected(bad):
    with pytest.raises(ValueError):
        list(annual_panel(StringIO(HEADER + fact('a', 1) + bad), CUTOFF))


def test_cannot_count_two_broker_labels_from_one_provider_or_reissue_one_report():
    first = fact('a', 1)
    for invalid in (
        fact('b', 5).replace('b.example/', 'A.example/elsewhere/'),
        fact('a', 9, '2026-12-10').replace('example/2026-12-10', 'example/2026-12-01'),
    ):
        with pytest.raises(ValueError):
            list(annual_panel(StringIO(HEADER + first + invalid), CUTOFF))


def test_cli_round_trip_respects_actual_capture_and_decimal_medians(tmp_path, capsys):
    path = tmp_path / 'reports.csv'
    path.write_text(HEADER + fact('a', 100) + fact('b', 105))
    main(['--reports', str(path), '--as-of', CUTOFF.isoformat()])
    (tmp_path / 'consensus.csv').write_text(capsys.readouterr().out)
    with closing(sqlite3.connect(':memory:')) as db:
        assert import_supplements(db, tmp_path)['consensus'] == 1
        assert not list(as_of(db, 'consensus', datetime.fromisoformat('2026-12-19T23:59:59Z')))
        estimate, = as_of(db, 'consensus', CUTOFF)
        assert str(estimate['value']) == '102.5'


def test_publisher_conflicts_in_stale_rows_are_still_invalid():
    stale = fact('b', 5, day='2026-01-10').replace('b.example/', 'a.example/')
    with pytest.raises(ValueError, match='publisher'):
        list(annual_panel(StringIO(HEADER + stale + fact('a', 1)), CUTOFF))
