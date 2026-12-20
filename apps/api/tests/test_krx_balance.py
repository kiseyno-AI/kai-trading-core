import pytest


def test_target_uses_all_twenty_breadth_five_regime_and_full_index_window():
    from app.krx_archive.balance import allocation

    prices = [100.] * 199 + [120.]
    sample = [[v, .8, .9] for v in prices]
    plan = allocation(sample)
    assert plan['weights'] == pytest.approx({'A': .7 * .08 / (.20 * (252 / 20)**.5),
                                             'B': .7 * .06 / (.20 * (252 / 20)**.5),
                                             'C': .7 * .04 / (.20 * (252 / 20)**.5)})
    assert allocation([[100., 1., 1.]] * 200)['weights'] == {'A': .3, 'B': .3, 'C': .3}
    assert allocation([*sample[:-1], [90., 1., 1.]])['weights'] == {'A': 0., 'B': 0., 'C': 0.}
    with pytest.raises(ValueError):
        allocation(sample[1:])


def test_rotation_pays_costs_once_per_leg_and_holds_between_reviews():
    from app.krx_archive.balance import accounts, settle_day

    book = accounts()
    purchase = 1.0015 * 1.00003505814
    sale = .9985 * .99796654028
    first = settle_day(book, {'A': .30, 'B': .20, 'C': 0.}, (100., 100.), (110., 100.))
    assert first['A']['nav'] == pytest.approx(1.03 / purchase)
    assert first['B']['nav'] == pytest.approx(1.02 / purchase)
    assert first['C']['nav'] == pytest.approx(1 / purchase)
    held = settle_day(book, None, (99., 100.), (90., 100.))
    assert held['A']['nav'] == pytest.approx(.97 / purchase)
    assert held['A']['mdd_pct'] == pytest.approx((.97 / 1.03 - 1) * 100)
    last = settle_day(book, dict.fromkeys('ABC', 0.), (90., 100.), (110., 100.))
    assert last['A']['nav'] == pytest.approx((.7 + .27 * sale / purchase) / purchase)
    assert first['A']['nav'] == pytest.approx(1.03 / purchase)
    assert last['A']['stock_pct'] == 0


def test_cd_lookup_is_one_bounded_dated_public_read(monkeypatch):
    from datetime import date

    import httpx

    from app.krx_archive.forward_prices import cd_prices

    calls = []
    row = {'localTradedAt': '2026-12-18', 'openPrice': '58,365', 'highPrice': '58,390',
           'lowPrice': '58,350', 'closePrice': '58,365', 'compareToPreviousClosePrice': '15',
           'accumulatedTradingVolume': 110881, 'compareToPreviousPrice': {'code': '2'}}

    def send(self, request, **kwargs):
        calls.append(str(request.url))
        return httpx.Response(200, json=[row], request=request)

    monkeypatch.setattr(httpx.Client, 'send', send)
    assert cd_prices(date(2026, 12, 18)) == (58365., 58365.)
    assert len(calls) == 1 and '/357870/' in calls[0]
    with pytest.raises(ValueError):
        cd_prices(date(2026, 12, 17))


@pytest.fixture()
def batch(monkeypatch, tmp_path):
    import hashlib
    import json
    from datetime import datetime

    from app.krx_archive import balance_job as job
    from app.krx_archive import forward_etf, forward_job
    from app.krx_archive.access import KST
    from app.krx_archive.sessions import xkrx

    root, upstream = tmp_path / 'balance', tmp_path / 'source'
    root.mkdir()
    upstream.mkdir()
    days = [str(d.date()) for d in xkrx().sessions_in_range('2026-01-02', '2026-12-28')]
    seed = {'as_of': days[-1], 'source_seed': 'pinned',
            'market': {d: [100., .8, .9] for d in days}}
    raw = json.dumps(seed).encode()
    (root / 'seed.json').write_bytes(raw)
    upstream_book = {'seed': 'pinned', 'version': 1, 'last': days[-1], 'next': '2026-12-29',
                     'index': [100.] * 200, 'signals': {'breadth': .8, 'regime': .9},
                     'records': [], 'timely': True}
    upstream_book['signals']['trend'] = .5
    upstream_book.update(accounts=forward_etf.accounts(), stocks=[], returns=[0.] * 19,
                         captured='2026-12-28T21:00', history=[[2025, .1, .2]], excluded={})
    monkeypatch.setattr(forward_job, 'participation', lambda rows: (.7, .1))

    def tick(iso):
        (upstream / 'ledger.json').write_text(json.dumps(upstream_book))
        monkeypatch.setattr(job, 'now', lambda: datetime.fromisoformat(iso).replace(tzinfo=KST))
        return job.run(root, upstream, tmp_path, hashlib.sha256(raw).hexdigest())

    def append(day, index):
        at_close = datetime.fromisoformat(day + 'T21:00').replace(tzinfo=KST)
        monkeypatch.setattr(forward_job, 'now', lambda: at_close)
        forward_job._advance(upstream_book, at_close.date(), {}, (index, 100., 110., 0.), 'test', {})

    monkeypatch.setattr(job, 'idle_snapshot', lambda _: {'active': False})
    monkeypatch.setattr(job, 'cd_prices', lambda d: (100., 100.))
    return job, tick, append, lambda: json.loads((root / 'ledger.json').read_text())


def test_first_plan_and_daily_marks_are_idempotent_and_month_end_is_forward_only(batch):
    _, tick, append, read = batch
    tick('2026-12-28T22:00')
    assert read()['records'] == []
    append('2026-12-29', 110.)
    tick('2026-12-29T22:00')
    original = read()
    assert original['records'][0]['accounts']['A']['nav'] == pytest.approx(1.021 / (1.0015 * 1.00003505814))
    tick('2026-12-30T02:00')
    assert read() == original
    append('2026-12-30', 80.)
    tick('2026-12-30T23:00')
    assert read()['records'][-1]['weights'] is None
    assert read()['plans']['2027-01-04']['weights'] == dict.fromkeys('ABC', 0.)
    append('2027-01-04', 120.)
    tick('2027-01-04T22:00')
    assert read()['records'][-1]['accounts']['A']['stock_pct'] == 0


def test_late_month_boundary_never_backdates_a_trade(batch):
    _, tick, append, read = batch
    tick('2026-12-28T23:00')
    append('2026-12-29', 101.)
    tick('2026-12-29T23:00')
    append('2026-12-30', 80.)
    tick('2027-01-04T22:00')
    append('2027-01-04', 80.)
    tick('2027-01-05T03:00')
    row = read()['records'][-1]
    assert row['skipped'] and row['weights'] is None
    assert row['accounts']['A']['stock_pct'] > 0


def test_month_end_plan_survives_cd_outage_restart_and_backoff(batch, monkeypatch, tmp_path):
    job, tick, append, read = batch
    tick('2026-12-28T23:00')
    append('2026-12-29', 101.)
    tick('2026-12-29T23:00')
    append('2026-12-30', 80.)
    with monkeypatch.context() as patch:
        def missing(day):
            raise ValueError('no close')
        patch.setattr(job, 'cd_prices', missing)
        assert tick('2026-12-30T22:00') == 'waiting_cd_ValueError'
        unchanged = read()
        assert unchanged['last'] == '2026-12-29'
        assert tick('2026-12-30T22:15') == 'backoff'
        assert read() == unchanged
    assert tick('2026-12-31T02:00') == 'updated'
    assert read()['plans'] == unchanged['plans']
    report = tmp_path / 'balance' / 'latest.md'
    report.unlink()
    assert tick('2026-12-31T03:00') == 'current'
    assert report.exists()


def test_busy_core_never_starts_a_quote(batch, monkeypatch, tmp_path):
    job, tick, _, _ = batch
    monkeypatch.setattr(job, 'idle_snapshot', lambda _: None)
    monkeypatch.setattr(job, 'cd_prices', lambda _: pytest.fail('unexpected HTTP'))
    assert tick('2026-12-28T22:00') == 'core_busy'
    assert not (tmp_path / 'balance' / 'ledger.json').exists()
    with pytest.raises(ValueError, match='separate'):
        job.run(tmp_path, tmp_path, tmp_path, 'same')


def test_bootstrap_cannot_buy_at_a_past_open(batch):
    _, tick, _, _ = batch
    with pytest.raises(ValueError, match='cutoff'):
        tick('2026-12-29T08:00')


def test_no_access_during_trading_hours(batch, monkeypatch, tmp_path):
    import sys

    job, tick, _, _ = batch
    tick('2026-12-29T01:00')
    import datetime

    from app.krx_archive.access import KST
    monkeypatch.setattr(job, 'now', lambda: datetime.datetime(2026, 12, 29, 10, tzinfo=KST))
    monkeypatch.setattr(sys, 'argv', ['balance', '--root', str(tmp_path), '--upstream', str(tmp_path),
                                     '--live', str(tmp_path), '--seed-sha', 'test'])
    monkeypatch.setattr(job, 'run', lambda **kw: pytest.fail('daytime'))
    job.main()


def test_do_not_start_from_an_outdated_seed(batch):
    _, tick, append, _ = batch
    append('2026-12-29', 105.)
    with pytest.raises(ValueError, match='stale cohort'):
        tick('2026-12-29T23:00')


def test_invalid_last_account_cannot_partially_settle_the_others():
    from copy import deepcopy

    from app.krx_archive.balance import accounts, settle_day

    book = accounts()
    book['C']['cash'] = -1.
    before = deepcopy(book)
    with pytest.raises(ValueError, match='portfolio'):
        settle_day(book, dict.fromkeys('ABC', .1), (100., 100.), (100., 100.))
    assert book == before


def test_failed_timer_clears_stale_success_without_exposing_data(batch, monkeypatch, tmp_path):
    import json
    import sys

    job, tick, _, read = batch
    tick('2026-12-28T22:00')
    original = read()
    root = tmp_path / 'balance'
    status = root / 'status.json'
    status.write_text('{"result":"current"}')
    monkeypatch.setattr(sys, 'argv', ['balance', '--root', str(root), '--upstream', str(tmp_path / 'source'),
                                     '--live', str(tmp_path), '--seed-sha', 'wrong'])
    monkeypatch.setattr(job.os, 'umask', lambda _: None)
    with pytest.raises(ValueError, match='seed'):
        job.main()
    assert json.loads(status.read_bytes())['result'] == 'error:ValueError'
    assert read() == original
