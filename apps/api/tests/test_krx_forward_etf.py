import pytest

from app.krx_archive.forward_etf import accounts, mark


def test_separate_cash_and_staggered_open_fills_marked_from_initial_capital():
    book = accounts()
    signals = {'trend': .5, 'breadth': .25, 'regime': .75}
    mark(book, 0, signals, 100., 120.)
    full = book['hold']['nav']
    assert full == pytest.approx(120 / (100 * 1.0015 * 1.00003505814))
    for name, fraction in [('hold5', .2), ('hold20', .05), ('trend5', .1),
                           ('trend20', .025), ('regime5', .15), ('breadth20', .0125)]:
        assert book[name]['nav'] == pytest.approx(1. + fraction * (full - 1.))
    mark(book, 1, None, 95., 90.)
    assert book['hold']['mdd'] == pytest.approx(-.25)
    assert book['hold']['nav'] == pytest.approx(full * .75)
    assert book['hold5']['nav'] == pytest.approx(.8 + full * .75 * .2)


def test_weight_uses_lagged_index_for_controls_and_full_close_for_regime():
    from app.krx_archive.forward_etf import targets
    sample = {'lead': [0., .04, .08], 'semis': [-.08, -.04, 0.]}
    bull = targets([100.] * 200 + [110.], .30, .1, -.07, sample)
    assert (bull['trend'], bull['breadth'], bull['regime']) == (1., .75, .75)
    bear = targets([100.] * 200 + [90.], .40, .07, 0., sample)
    assert (bear['trend'], bear['regime']) == (1., .75)
    weak = targets([100.] * 199 + [95., 90.], .61, 0., 0., sample)
    assert (weak['trend'], weak['breadth'], weak['regime']) == (.5, .75, .5)


def test_stock_counts_exclude_nontrading_series_jumps_and_incomplete_windows():
    from app.krx_archive.forward_etf import participation

    rows = [{'KOSPI-1': 100 + i, 'KOSPI-2': 100, 'KOSDAQ-3': 200 - i,
             'KOSDAQ-4': 200 if i < 50 else 400 + i} for i in range(61)]
    assert participation(rows, minimum=1) == (.5, -1.)
    with pytest.raises(ValueError, match='incomplete board'):
        participation(rows, minimum=2)
    del rows[50]['KOSDAQ-3']
    with pytest.raises(ValueError):
        participation(rows, minimum=1)


def test_reject_stale_or_conflicting_sessions_and_use_official_change():
    from datetime import date

    from app.krx_archive.forward_prices import parse_prices

    day = date(2026, 12, 18)
    index = 'Date,Open,Close,High,Low\n2026-12-18,100,101,102,99\n'
    quotes = [{'localTradedAt': '2026-12-18', 'openPrice': '10,020', 'highPrice': '10,100',
               'lowPrice': '9,990', 'closePrice': '10,050', 'compareToPreviousClosePrice': '50',
               'accumulatedTradingVolume': 180, 'compareToPreviousPrice': {'code': '2'}}]
    assert parse_prices(day, index, quotes, quotes) == pytest.approx((101., 10020, 10050, .005))
    for bad in ([], quotes * 2, [{**quotes[0], 'localTradedAt': '2026-12-17'}],
                [{**quotes[0], 'closePrice': '0'}]):
        with pytest.raises(ValueError):
            parse_prices(day, index, quotes, bad)
    with pytest.raises(ValueError):
        parse_prices(day, index.replace('12-18', '12-17'), quotes, quotes)


@pytest.fixture()
def replay(tmp_path, monkeypatch):
    import hashlib
    import json
    from datetime import datetime

    from app.krx_archive import forward_job as job
    from app.krx_archive.access import KST

    def stocks(n):
        return {f'{board}-{i:06d}': 1000 + n for i in range(360) for board in ('KOSPI', 'KOSDAQ')}

    seed = json.dumps({'last': '2026-12-17', 'stocks': [stocks(i) for i in range(60)],
                       'index': [90.] * 200, 'returns': [0.] * 19, 'history': [[2025, .1, -.1]]}).encode()
    (tmp_path / 'seed.json').write_bytes(seed)
    monkeypatch.setattr(job, 'idle_snapshot', lambda _: {'active': False})
    monkeypatch.setattr(job, 'stock_closes', lambda d: (stocks(60 + d.day), {}))
    monkeypatch.setattr(job, 'public_prices', lambda d, **kw: (80., 100, 110, None if kw.get('benchmarks_only') else .01))

    def tick(iso, **kw):
        monkeypatch.setattr(job, 'now', lambda: datetime.fromisoformat(iso).replace(tzinfo=KST))
        return job.run(tmp_path, tmp_path, tmp_path, hashlib.sha256(seed).hexdigest(), **kw)

    return job, tick, lambda: json.loads((tmp_path / 'ledger.json').read_text())


def test_friday_plan_persists_until_monday_and_duplicate_run_cannot_trade_twice(replay, tmp_path):
    _job, tick, read = replay
    tick('2026-12-18T23:00')
    assert read()['records'] == []
    assert read()['next'] == '2026-12-21'
    tick('2026-12-20T03:00')
    tick('2026-12-21T06:30')
    assert read()['records'] == []
    tick('2026-12-21T23:00')
    ledger = read()
    assert ledger['records'][0]['accounts']['trend20']['weight'] == 1.
    assert ledger['signals']['trend'] == .5
    (tmp_path / 'comparison.json').unlink()
    tick('2026-12-22T03:00')
    assert ledger == read()
    assert (tmp_path / 'comparison.json').exists()


def test_late_data_cannot_buy_retroactively_and_missing_input_does_not_advance(replay, monkeypatch):
    job, tick, read = replay
    tick('2026-12-21T23:00')
    with monkeypatch.context() as patch:
        patch.setattr(job, 'stock_closes', lambda _: ({}, {}))
        assert tick('2026-12-22T02:00') != 'updated'
        assert read()['last'] == '2026-12-18'
    tick('2026-12-22T03:30')
    assert read()['records'] == []
    assert read()['next'] == '2026-12-22'
    tick('2026-12-22T22:30')
    assert read()['records'][0]['day'] == '2026-12-22'
    tick('2026-12-24T23:00')
    tick('2026-12-25T02:00')
    assert read()['records'][-1]['accounts']['trend5']['weight'] is None
    assert read()['next'] == '2026-12-28'


def test_busy_offline_or_budget_exhausted_never_writes_a_fake_close(replay, monkeypatch, tmp_path):
    job, tick, _read = replay
    calls = []

    def unready(day):
        calls.append(day)
        raise ValueError('no quote')

    monkeypatch.setattr(job, 'public_prices', unready)
    with monkeypatch.context() as patch:
        patch.setattr(job, 'idle_snapshot', lambda _: None)
        tick('2026-12-19T02:00')
        assert not calls
    for t in ('02:00', '02:15', '03:00', '04:00', '05:00', '06:00'):
        tick('2026-12-19T' + t)
    assert len(calls) == 4
    assert not (tmp_path / 'ledger.json').exists()


def test_catch_up_prefers_dated_local_receipt_and_never_replaces_missing_data_with_zero(replay, tmp_path, monkeypatch):
    import json

    job, tick, read = replay
    folder = tmp_path / '2026-12-21' / 'fsc-etf'
    folder.mkdir(parents=True)
    row = {'basDt': '20261218', 'mkp': '100', 'hipr': '110', 'lopr': '95', 'clpr': '101',
           'trqu': '20', 'vs': '-2', 'bssIdxClpr': '89', 'bssIdxIdxNm': '코스피 200'}
    (folder / 'rows.json').write_text(json.dumps([{**row, 'srtnCd': k} for k in ('069500', '091160')]))
    monkeypatch.setattr(job, 'public_prices', lambda _: pytest.fail('unexpected HTTP'))
    receipt = folder / 'receipt.json'
    receipt.write_text(json.dumps({'source_day': '2026-12-17'}))
    assert tick('2026-12-18T22:00') == 'waiting_ValueError'
    receipt.write_text(json.dumps({'source_day': '2026-12-18'}))
    assert tick('2026-12-18T23:00') == 'updated'
    assert read()['source'] == 'fsc'
    assert read()['returns'][-1] == pytest.approx(-2 / 103)


def test_hold_sleeve_skipped_on_a_late_day_only_enters_once():
    book = accounts()
    signals = {'trend': .5, 'breadth': .25, 'regime': .75}
    for i in range(42):
        mark(book, i, None if i == 1 else signals, 100 + i, 100 + i)
    for period in (5, 20):
        acct = book[f'hold{period}']
        assert acct['weight'] is None
        assert acct['sleeves'][1][1] == pytest.approx(1 / period / (101 + period) / 1.0015 / 1.00003505814)


def test_crash_during_publication_rebuilds_report_without_another_fill(replay, monkeypatch):
    job, tick, read = replay
    tick('2026-12-18T23:00')
    with monkeypatch.context() as patch:
        def fail(*args):
            raise OSError('disk full')
        patch.setattr(job, '_publish', fail)
        with pytest.raises(OSError):
            tick('2026-12-21T23:00')
    before = read()
    assert len(before['records']) == 1
    tick('2026-12-22T02:00')
    assert before == read()


@pytest.mark.parametrize(("field", "bad"), [
    ("symbol_id", 8), ("source", "kis"), ("high_price", 99), ("repair_origin_eod_run_id", 3),
    ("volume", 0), ("volume", 9), ("market", "KOSPI"), ("market_cap", 510),
    ("close_price", False), ("close_price", 101.5), ("listed_shares", 0),
    ("trade_date", "prior"), ("captured_at", "late"), ("captured_at", "early"), ("updated_at", "late"),
])
def test_paper_breadth_requires_regular_close_evidence(monkeypatch, field, bad):
    from datetime import date, datetime, timedelta
    from types import SimpleNamespace

    from app.krx_archive import forward_prices
    from app.krx_archive.access import KST

    day = date(2026, 12, 29)
    at = datetime(2026, 12, 29, 20, 10, tzinfo=KST)
    cutoff = datetime(2026, 12, 30, 8, tzinfo=KST)
    monkeypatch.setattr(forward_prices, 'now', lambda: cutoff + timedelta(hours=1))
    value = SimpleNamespace(
        market='KOSDAQ', scope_key='012340', market_date=day, symbol_id=7,
        captured_at=at, created_at=at, updated_at=at,
        payload={'market': 'KOSDAQ', 'close_price': 101, 'volume': 7, 'listed_shares': 5, 'market_cap': 500},
    )
    bar = SimpleNamespace(
        source='pykrx', symbol_id=7, trade_date=day, captured_at=at, repair_origin_eod_run_id=None,
        open_price=98, high_price=102, low_price=98, close_price=100, volume=3, turnover=300,
    )
    assert forward_prices.validated_closes([(value, bar)]) == ({'KOSDAQ-012340': 100}, {})
    assert value.payload['close_price'] == 101
    replacements = {"prior": day - timedelta(days=1), "late": cutoff, "early": at - timedelta(hours=6)}
    if field in value.payload and field != "volume":
        value.payload[field] = bad
    else:
        setattr(value if field == "updated_at" else bar, field, replacements.get(bad, bad))
    with pytest.raises(ValueError, match='excessive invalid'):
        forward_prices.validated_closes([(value, bar)])


def test_single_bad_cap_can_be_excluded_but_more_than_one_percent_per_board_blocks():
    from datetime import date
    from types import SimpleNamespace

    from app.krx_archive.forward_prices import validated_closes

    def row(i, cap):
        return SimpleNamespace(
            market='KOSPI', scope_key=f'{i:06d}', market_date=date(2026, 12, 29),
            payload={'close_price': '100', 'volume': '3', 'listed_shares': '5', 'market_cap': cap},
        ), None

    rows = [row(i, '500') for i in range(99)]
    missing = row(99, '501')
    valid, exclusions = validated_closes([*rows, missing])
    assert len(valid) == 99 and exclusions == {'KOSPI': 1}
    with pytest.raises(ValueError):
        validated_closes([*rows[:-1], missing])
    with pytest.raises(ValueError):
        validated_closes([*rows, rows[0]])


def test_falling_change_is_signed_and_checked_against_direction():
    from datetime import date

    from app.krx_archive.forward_prices import parse_prices

    day = date(2026, 12, 18)
    index = 'Date,Close,High,Low\n2026-12-18,790.88,795,782\n'
    row = {'localTradedAt': '2026-12-18', 'openPrice': '92,885', 'highPrice': '95,185',
           'lowPrice': '91,265', 'closePrice': '91,800.0', 'accumulatedTradingVolume': 2074145,
           'compareToPreviousClosePrice': '-1,000', 'compareToPreviousPrice': {'code': '5'}}
    assert parse_prices(day, index, [row], [row])[-1] == pytest.approx(-1000 / 92800)
    with pytest.raises(ValueError):
        parse_prices(day, index, [row], [{**row, 'compareToPreviousClosePrice': '1,000'}])

    for meta in (None, {}, [], {'code': None}, '5'):
        with pytest.raises(ValueError, match='direction'):
            parse_prices(day, index, [row], [{**row, 'compareToPreviousPrice': meta}])
    del row['compareToPreviousPrice']
    with pytest.raises(ValueError, match='direction'):
        parse_prices(day, index, [row], [row])


def test_unexpected_seed_fields_cannot_inject_a_plan(tmp_path):
    import hashlib

    from app.krx_archive.forward_job import _load

    raw = b'{"version": 1, "timely":true}'
    (tmp_path / 'seed.json').write_bytes(raw)
    with pytest.raises(ValueError, match='seed'):
        _load(tmp_path / 'ledger.json', hashlib.sha256(raw).hexdigest())


def test_timer_does_no_work_out_of_hours_even_on_weekends(replay, monkeypatch, tmp_path):
    import sys

    job, tick, _read = replay
    tick('2026-12-20T16:00')
    monkeypatch.setattr(sys, 'argv', ['forward', '--root', str(tmp_path), '--archive', str(tmp_path),
                                     '--live', str(tmp_path), '--seed-sha', 'test'])
    monkeypatch.setattr(job, 'run', lambda **kwargs: pytest.fail('outside the timer window'))
    job.main()
    with pytest.raises(SystemExit, match='initial weekend'):
        monkeypatch.setattr(sys, 'argv', [*sys.argv, '--prime'])
        job.main()


def test_only_passive_benchmarks_without_publishing_legacy_models(replay, tmp_path, monkeypatch):
    import hashlib
    from datetime import datetime

    from app.krx_archive.access import KST

    job, _, read = replay
    sha = hashlib.sha256((tmp_path / "seed.json").read_bytes()).hexdigest()
    args = tmp_path, tmp_path, tmp_path, sha
    for d in (18, 21):
        monkeypatch.setattr(job, 'now', lambda: datetime(2026, 12, d, 23, tzinfo=KST))
        assert job.run(*args, benchmarks_only=True) == 'updated'
    assert set(read()['records'][-1]['accounts']) == {'hold', 'hold5', 'hold20'}
    assert not (tmp_path / 'latest.md').exists()
    with pytest.raises(ValueError):
        job.run(*args)


@pytest.mark.parametrize('missing,expected', [
    ('ks200', 'waiting_ks200_ValueError'),
    ('069500', 'waiting_069500_ValueError'),
    (None, 'updated'),
])
def test_benchmark_requires_only_exact_index_and_fund(replay, monkeypatch, tmp_path, missing, expected):
    from app.krx_archive import forward_prices

    job, tick, read = replay
    calls = []

    def index(client, url):
        calls.append('ks200')
        return '' if missing == 'ks200' else 'Date,Open,Close,High,Low\n2026-12-18,100,101,102,99\n'

    def fund(client, code):
        calls.append(code)
        if code == missing:
            raise ValueError('private provider payload')
        assert code == '069500'
        return [{'localTradedAt': '2026-12-18', 'openPrice': '100', 'highPrice': '110', 'lowPrice': '95',
                 'closePrice': '101', 'compareToPreviousClosePrice': '1', 'accumulatedTradingVolume': 180,
                 'compareToPreviousPrice': {'code': '2'}}]

    monkeypatch.setattr(job, 'public_prices', forward_prices.public_prices)
    monkeypatch.setattr(forward_prices, '_read', index)
    monkeypatch.setattr(forward_prices, '_fund', fund)
    assert tick('2026-12-18T22:00', benchmarks_only=True) == expected
    assert calls == (['ks200'] if missing == 'ks200' else ['ks200', '069500'])
    if missing:
        assert not (tmp_path / 'ledger.json').exists()
    else:
        assert read()['index'][-1] == 101
        assert 'semis' not in read()['signals']


def test_exhausted_public_budget_does_not_block_local_benchmark_receipt(replay, tmp_path, monkeypatch):
    import json

    job, tick, read = replay
    usage = tmp_path / 'attempts.json'
    usage.write_text(json.dumps({'day': '2026-12-21', 'count': 4, 'at': '2026-12-21T04:00:00+09:00'}))
    def no_http(*args, **kwargs):
        raise AssertionError('unexpected HTTP')

    monkeypatch.setattr(job, 'public_prices', no_http)
    assert tick('2026-12-21T05:00', benchmarks_only=True) == 'backoff'
    folder = tmp_path / '2026-12-21' / 'fsc-etf'
    folder.mkdir(parents=True)
    row = {'basDt': '20261218', 'mkp': '100', 'hipr': '110', 'lopr': '95', 'clpr': '101',
           'trqu': '20', 'vs': '-2', 'bssIdxClpr': '89', 'bssIdxIdxNm': '코스피 200', 'srtnCd': '069500'}
    (folder / 'rows.json').write_text(json.dumps([row]))
    receipt = folder / 'receipt.json'
    receipt.write_text(json.dumps({'source_day': '2026-12-17'}))
    assert tick('2026-12-21T05:30', benchmarks_only=True) == 'waiting_fsc_ValueError'
    receipt.write_text(json.dumps({'source_day': '2026-12-18'}))
    (folder / 'rows.json').write_text(json.dumps([{**row, 'bssIdxIdxNm': None}]))
    assert tick('2026-12-21T05:45', benchmarks_only=True) == 'waiting_fsc_ValueError'
    (folder / 'rows.json').write_text(json.dumps([row]))
    assert tick('2026-12-21T06:00', benchmarks_only=True) == 'updated'
    assert read()['source'] == 'fsc' and read()['index'][-1] == 89
    assert json.loads(usage.read_bytes())['count'] == 4
    assert tick('2026-12-21T06:20', benchmarks_only=True) == 'current'


def test_snapshot_budget_is_bounded_even_if_public_budget_is_unused(replay, tmp_path, monkeypatch):
    import json

    job, tick, _read = replay
    snapshots = tmp_path / 'snapshot-attempts.json'
    snapshots.write_text(json.dumps({'day': '2026-12-18', 'count': 4, 'at': '2026-12-18T21:00:00+09:00'}))

    def unavailable(day):
        raise ValueError('do not journal SQL')

    monkeypatch.setattr(job, 'stock_closes', unavailable)
    assert tick('2026-12-18T22:00', benchmarks_only=True) == 'backoff'
    assert not (tmp_path / 'attempts.json').exists()
    assert tick('2026-12-19T02:00', benchmarks_only=True) == 'waiting_valuations_ValueError'
    assert tick('2026-12-19T02:20', benchmarks_only=True) == 'backoff'
    assert json.loads(snapshots.read_bytes())['count'] == 1
    assert not (tmp_path / 'ledger.json').exists()
