import sqlite3
from contextlib import closing

from app.krx_archive.action_coverage import reconcile


def test_share_change_needs_prior_session_and_identical_listing(tmp_path):
    prices = tmp_path / 'prices.db'
    with closing(sqlite3.connect(prices)) as db:
        db.execute('CREATE TABLE prices(day, series, market, symbol, name, shares)')
        db.executemany('INSERT INTO prices VALUES (?, "stock", "KOSPI", ?, ?, ?)', [
            ('2024-01-02', '005930', 'Samsung', 100),
            ('2024-01-03', '005930', 'Samsung', 150),
            ('2024-01-02', '000660', 'Hynix', 100),
            ('2024-01-04', '000660', 'Hynix', 150),
        ])
        db.commit()
    kind = tmp_path / 'issues.db'
    with closing(sqlite3.connect(kind)) as db:
        db.execute('CREATE TABLE kind_issues(symbol, proposed_day, share_change, reason, known_at)')
        db.executemany('INSERT INTO kind_issues VALUES (?, ?, 50, "change", "2026-12-20")', [
            ('005930', '2024-01-03'), ('000660', '2024-01-04'),
        ])
        db.commit()
    result = reconcile(prices, [kind])
    assert result['counts'] == {'matched': 1, 'missing': 1}
    assert result['observations'][0]['symbol'] == '005930'
    assert result['observations'][0]['prior_shares'] == 100
    assert result['observations'][0]['shares'] == 150


def test_overlapping_exports_and_inconclusive_share_counts_are_excluded(tmp_path):
    archive = tmp_path / 'archive.db'
    with closing(sqlite3.connect(archive)) as db:
        db.execute('CREATE TABLE prices(day, series, market, symbol, name, shares)')
        db.execute('CREATE TABLE kind_issues(symbol, proposed_day, share_change, reason)')
        for code, prior, current, delta, new_name in [
            ('000001', 100, 100, 0, 'A'),
            ('000002', 0, 50, 50, 'A'),
            ('000003', 100, 150, 50, 'A'),
            ('000004', 100, 150, 50, 'B'),
            ('000005', 100, 150, 60, 'A'),
        ]:
            db.executemany("INSERT INTO prices VALUES (?, 'stock', 'KOSDAQ', ?, ?, ?)", [
                ('2024-01-05', code, 'A', prior), ('2024-01-08', code, new_name, current)
            ])
            db.execute("INSERT INTO kind_issues VALUES (?, '2024-01-08', ?, 'issue')", (code, delta))
        db.execute("INSERT INTO kind_issues SELECT * FROM kind_issues WHERE symbol='000003'")
        db.commit()
    result = reconcile(archive, [archive])
    assert result['observations'] == []
    assert result['counts'] == {
        'zero_change': 1, 'invalid_shares': 1, 'ambiguous': 2,
        'identity_conflict': 1, 'different': 1,
    }
    assert reconcile(archive, [archive, archive])['counts'] == {'ambiguous': 12}
