from copy import deepcopy
from datetime import date
import subprocess
from unittest.mock import Mock

import pytest

from app.core.settings import settings
from app.forecast_context import service


MARKET_DATE = date(2026, 11, 6)
CUTOFF = '2026-11-06T14:00:00+00:00'


def price_bars(count=128):
    sessions = service.KRX_EXCHANGE_CALENDAR.sessions_in_range('2025-01-01', MARKET_DATE.isoformat())[-count:]
    return [
        {'trade_date': session.date().isoformat(), 'close_price': 100,
         'captured_at': '2026-11-06T12:00:00+00:00', 'source': 'fixture'}
        for session in reversed(sessions)
    ]


def reported_price_bars():
    # Explicit closures keep this regression independent of the calendar's holiday omissions.
    return [
        row for row in price_bars(512)
        if row['trade_date'] >= '2025-08-01'
        and row['trade_date'] not in {'2026-06-03', '2026-07-17'}
    ]


def worker_response(request):
    return {
        'model_id': service.MODEL_ID, 'model_revision': service.MODEL_REVISION,
        'package_version': service.PACKAGE_VERSION, 'backend': 'mlx',
        'items': [
            {'symbol': item['symbol'], 'quantiles': [[98, 99, 99.5, 100, 101, 102, 103, 103.5, 104] for _ in range(20)]}
            for item in request['series']
        ],
    }


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setattr(settings, 'timesfm_enabled', True)
    monkeypatch.setattr(settings, 'timesfm_context_length', 512)
    monkeypatch.setattr(settings, 'timesfm_min_context_length', 128)
    monkeypatch.setattr(settings, 'timesfm_batch_size', 32)
    histories = {'005930': price_bars()}
    loader = Mock(side_effect=lambda **_: deepcopy(histories))
    worker = Mock(side_effect=worker_response)
    monkeypatch.setattr(service, 'load_stored_price_bars_by_symbol', loader)
    monkeypatch.setattr(service, '_run_worker', worker)
    return service.TimesFMForecastService(), histories, loader, worker


def build(instance, symbols=None, cutoff=CUTOFF):
    return instance.build_for_symbols(
        market_date=MARKET_DATE, symbols=symbols or ['005930'], knowledge_cutoff_at=cutoff,
    )


def test_disabled_never_reads_prices_or_runs_model(configured, monkeypatch):
    instance, _, loader, worker = configured
    monkeypatch.setattr(settings, 'timesfm_enabled', False)
    assert build(instance) == {}
    loader.assert_not_called()
    worker.assert_not_called()


def test_sorted_price_window_quantiles_percent_units_and_cache(configured):
    instance, _, _, worker = configured
    result = worker_response({'series': [{'symbol': '005930'}]})
    result['items'][0]['quantiles'][2] = [90, 91, 92, 93, 94, 95, 96, 97, 98]
    worker.side_effect = None
    worker.return_value = result
    evidence = build(instance)['005930']
    assert evidence['status'] == 'available'
    assert evidence['context_points'] == 128
    assert evidence['input_end_date'] == MARKET_DATE.isoformat()
    assert evidence['calibration_status'] == 'not_evaluated'
    assert evidence['adjustment_status'] == 'not_verified'
    assert 'confidence' not in evidence
    assert [row['trading_bars'] for row in evidence['horizons']] == [1, 3, 5, 20]
    for horizon in evidence['horizons']:
        if horizon['trading_bars'] == 3:
            assert horizon['price_q50'] == 94
            assert horizon['return_q10_pct'] == pytest.approx(-10)
            assert horizon['median_return_pct'] == pytest.approx(-6)
            assert horizon['return_q90_pct'] == pytest.approx(-2)
            continue
        assert horizon['return_q10_pct'] == pytest.approx(-2)
        assert horizon['median_return_pct'] == pytest.approx(1)
        assert horizon['return_q90_pct'] == pytest.approx(4)
    assert build(instance)['005930'] == evidence
    worker.assert_called_once()
    assert worker.call_args.args[0]['horizon'] == 20
    assert len(worker.call_args.args[0]['series'][0]['values']) == 128


@pytest.mark.parametrize('context_length,points,start_date', [
    (512, 308, '2025-08-01'),
    (128, 128, '2026-04-29'),
])
def test_confirmed_holidays_do_not_create_price_gaps(
    configured, monkeypatch, context_length, points, start_date,
):
    instance, histories, _, worker = configured
    monkeypatch.setattr(settings, 'timesfm_context_length', context_length)
    histories['005930'] = reported_price_bars()
    assert len(histories['005930']) == 308

    evidence = build(instance)

    assert evidence['005930']['status'] == 'available'
    assert evidence['005930']['context_points'] == points
    assert evidence['005930']['input_start_date'] == start_date
    assert evidence['005930']['calendar_source'] == 'exchange_calendars:XKRX+core_2026_closures_v1'
    assert build(instance) == evidence
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {}
    worker.assert_called_once()


@pytest.mark.parametrize('missing_date', ['2026-06-04', '2026-07-20'])
def test_genuine_price_gap_beside_confirmed_holiday_is_rejected(configured, missing_date):
    instance, histories, _, worker = configured
    histories['005930'] = [row for row in reported_price_bars() if row['trade_date'] != missing_date]

    assert build(instance)['005930']['reason'] == 'missing_or_non_session_price_bars'
    worker.assert_not_called()


@pytest.mark.parametrize('holiday', ['2026-06-03', '2026-07-17'])
def test_price_bar_on_confirmed_holiday_is_rejected(configured, holiday):
    instance, histories, _, worker = configured
    histories['005930'] = reported_price_bars()
    histories['005930'].append({**histories['005930'][0], 'trade_date': holiday})

    assert build(instance)['005930']['reason'] == 'missing_or_non_session_price_bars'
    worker.assert_not_called()


@pytest.mark.parametrize('holiday', [date(2026, 6, 3), date(2026, 7, 17)])
def test_confirmed_holiday_cannot_be_forecast_market_date(configured, holiday):
    instance, _, loader, worker = configured

    evidence = instance.build_for_symbols(
        market_date=holiday, symbols=['005930'], knowledge_cutoff_at=CUTOFF,
    )

    assert evidence['005930']['reason'] == 'not_a_krx_session'
    loader.assert_not_called()
    worker.assert_not_called()


@pytest.mark.parametrize('mutation,reason', [
    (lambda rows: rows[0].update(captured_at=CUTOFF), 'price_not_available_at_cutoff'),
    (lambda rows: rows[0].update(captured_at='2026-11-07T00:00:00+00:00'), 'price_not_available_at_cutoff'),
    (lambda rows: rows[0].update(captured_at='2026-11-06T12:00:00'), 'invalid_price_timestamp'),
    (lambda rows: rows[0].update(close_price=float('nan')), 'invalid_close_price'),
    (lambda rows: rows[0].update(close_price=0), 'invalid_close_price'),
    (lambda rows: rows[1].update(trade_date=rows[0]['trade_date']), 'duplicate_price_dates'),
    (lambda rows: rows.pop(0), 'missing_market_date_bar'),
    (lambda rows: rows.pop(), 'insufficient_price_history'),
])
def test_bad_price_data_does_not_infer(configured, mutation, reason):
    instance, histories, _, worker = configured
    mutation(histories['005930'])
    evidence = build(instance)['005930']
    assert evidence['status'] == 'unavailable'
    assert evidence['reason'] == reason
    worker.assert_not_called()


def test_missing_session_is_not_silently_compressed(configured):
    instance, histories, _, worker = configured
    histories['005930'] = price_bars(129)
    histories['005930'].pop(50)
    assert build(instance)['005930']['reason'] == 'missing_or_non_session_price_bars'
    worker.assert_not_called()


def test_pre_finality_cutoff_never_reads_price_history(configured):
    instance, _, loader, worker = configured
    evidence = build(instance, cutoff='2026-11-06T06:30:00+00:00')['005930']
    assert evidence['reason'] == 'session_not_finalized_at_cutoff'
    loader.assert_not_called()
    worker.assert_not_called()


def test_model_timeout_is_optional_and_retry_is_bounded(configured):
    instance, _, _, worker = configured
    worker.side_effect = subprocess.TimeoutExpired('worker', 120)
    assert build(instance)['005930']['reason'] == 'forecast_worker_timeout'
    assert build(instance)['005930']['reason'] == 'forecast_worker_cooldown'
    worker.assert_called_once()


@pytest.mark.parametrize('invalid_row', [
    [1] * 8, [1, 2, 3, 4, float('inf'), 6, 7, 8, 9],
    [1, 2, 3, 4, 3, 6, 7, 8, 9], [-1] * 9,
])
def test_malformed_or_crossed_quantiles_never_become_evidence(configured, invalid_row):
    instance, _, _, worker = configured
    result = worker_response({'series': [{'symbol': '005930'}]})
    result['items'][0]['quantiles'][0] = invalid_row
    worker.side_effect = None
    worker.return_value = result
    evidence = build(instance)['005930']
    assert evidence['status'] == 'unavailable'
    assert 'horizons' not in evidence
    assert build(instance)['005930'] == evidence
    worker.assert_called_once()


def test_invalid_forecast_retries_after_input_cooldown(configured, monkeypatch):
    instance, _, _, worker = configured
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(service, 'monotonic', clock)
    invalid = worker_response({'series': [{'symbol': '005930'}]})
    invalid['items'][0]['quantiles'][0] = [-1] * 9
    worker.side_effect = None
    worker.return_value = invalid
    assert build(instance)['005930']['reason'] == 'invalid_forecast_values'
    worker.side_effect = worker_response
    clock.return_value = 100.0 + service.FAILURE_COOLDOWN_SECONDS - 1
    assert build(instance)['005930']['status'] == 'unavailable'
    worker.assert_called_once()
    clock.return_value += 1
    assert build(instance)['005930']['status'] == 'available'
    assert worker.call_count == 2


def test_invalid_forecast_cooldown_is_isolated_by_input(configured):
    instance, histories, _, worker = configured
    histories['000660'] = price_bars()

    def mixed_response(request):
        response = worker_response(request)
        for item in response['items']:
            if item['symbol'] == '005930':
                item['quantiles'][0] = [-1] * 9
        return response

    worker.side_effect = mixed_response
    assert build(instance)['005930']['reason'] == 'invalid_forecast_values'
    result = build(instance, ['005930', '000660'])
    assert result['005930']['status'] == 'unavailable'
    assert result['000660']['status'] == 'available'
    assert [item['symbol'] for item in worker.call_args.args[0]['series']] == ['000660']
    worker.side_effect = worker_response
    histories['005930'][70]['close_price'] = 99
    assert build(instance)['005930']['status'] == 'available'
    assert worker.call_count == 3


def test_batch_failure_does_not_hide_valid_other_symbol(configured):
    instance, histories, _, worker = configured
    histories['000660'] = price_bars()
    histories['000660'][0]['close_price'] = 0
    result = build(instance, ['005930', '000660'])
    assert result['005930']['status'] == 'available'
    assert result['000660']['status'] == 'unavailable'
    assert [row['symbol'] for row in worker.call_args.args[0]['series']] == ['005930']


def test_legacy_evidence_revalidates_and_same_cache_supplies_third_close(configured, monkeypatch):
    instance, _, _, worker = configured
    with monkeypatch.context() as before:
        before.setattr(service, 'HORIZONS', (1, 5, 20))
        legacy = build(instance)
    current = build(instance)
    assert [row['trading_bars'] for row in legacy['005930']['horizons']] == [1, 5, 20]
    assert [row['trading_bars'] for row in current['005930']['horizons']] == [1, 3, 5, 20]
    assert legacy['005930']['input_fingerprint'] == current['005930']['input_fingerprint']
    assert legacy['005930']['evidence_fingerprint'] != current['005930']['evidence_fingerprint']
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=legacy, knowledge_cutoff_at=CUTOFF,
    ) == {}
    worker.assert_called_once()


def test_source_revalidation_never_infers_and_catches_historical_revision(configured):
    instance, histories, _, worker = configured
    evidence = build(instance)
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {}
    histories['005930'][70]['close_price'] = 99
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {'005930': 'forecast_source_changed'}
    worker.assert_called_once()


def test_evidence_mutation_and_cutoff_change_are_rejected(configured):
    instance, _, _, _ = configured
    evidence = build(instance)
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence,
        knowledge_cutoff_at='2026-11-06T14:01:00+00:00',
    ) == {'005930': 'forecast_cutoff_mismatch'}
    evidence['005930']['horizons'][0]['price_q50'] = 1000
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {'005930': 'forecast_evidence_fingerprint_mismatch'}


def test_status_mutation_cannot_bypass_input_fence(configured):
    instance, _, _, _ = configured
    evidence = build(instance)
    evidence['005930']['status'] = 'unavailable'
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {'005930': 'forecast_evidence_fingerprint_mismatch'}


def test_authentic_unavailable_is_neutral_without_prices_or_model(configured):
    instance, _, loader, worker = configured
    evidence = {'005930': service.unavailable_evidence('005930', MARKET_DATE, 'forecast_worker_failed')}
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {}
    loader.assert_not_called()
    worker.assert_not_called()


def test_worker_runs_offline_with_timeout_and_exact_interpreter(monkeypatch):
    response = worker_response({'series': [{'symbol': '005930'}]})
    run = Mock(return_value=subprocess.CompletedProcess([], 0, service.json.dumps(response), ''))
    monkeypatch.setattr(service.subprocess, 'run', run)
    monkeypatch.setattr(settings, 'timesfm_python_executable', '/test/worker/python')
    assert service._run_worker({'series': []})['backend'] == 'mlx'
    assert run.call_args.args[0] == ['/test/worker/python', '-m', 'app.forecast_context.mlx_runner']
    assert run.call_args.kwargs['env']['HF_HUB_OFFLINE'] == '1'
    assert run.call_args.kwargs['timeout'] == settings.timesfm_timeout_seconds
    assert run.call_args.kwargs.get('shell', False) is False


def test_worker_wrong_model_identity_is_rejected(monkeypatch):
    response = worker_response({'series': []})
    response['model_revision'] = 'another-revision'
    monkeypatch.setattr(service.subprocess, 'run', Mock(return_value=subprocess.CompletedProcess([], 0, service.json.dumps(response), '')))
    with pytest.raises(service.ForecastUnavailable, match='worker_model_identity_mismatch'):
        service._run_worker({})


@pytest.fixture
def july_batch(configured, monkeypatch):
    from datetime import datetime
    from sqlalchemy.orm import sessionmaker
    from app import db
    from app.db_models import DailyMarketRiskSnapshot as Risk, DailyPriceBar as Bar, Symbol

    instance, histories, _, worker = configured
    with db.isolated_engine.connect() as connection:
        for table in (Symbol.__tablename__, Bar.__tablename__, Risk.__tablename__):
            connection.exec_driver_sql(f'CREATE TEMP TABLE {table} AS SELECT * FROM {table} WITH NO DATA')
        monkeypatch.setattr(db, 'SessionLocal', sessionmaker(bind=connection))
        connection.execute(Symbol.__table__.insert().values(id=7, symbol='005930', market='KOSPI', name_ko='fixture'))
        bar = dict(open_price=106, high_price=96, low_price=101, close_price=98, volume=250, turnover=24500)
        captured = '2026-07-24T03:00:00+09:00'
        historical = next(r for r in histories['005930'] if r['trade_date'] == '2026-07-23')
        historical.update(**bar, captured_at=captured, source='pykrx')
        connection.execute(Bar.__table__.insert().values(
            **bar, id=8, symbol_id=7, trade_date=date(2026, 7, 23), eod_run_id=394, source='pykrx',
            captured_at=datetime.fromisoformat(captured),
        ))
        raw = dict(trht_yn='N', stck_prpr='101', stck_oprc='98', stck_hgpr='106', stck_lwpr='96',
                   acml_vol='250', acml_tr_pbmn='25000', stck_prdy_clpr='100')
        payload = dict(feature_version='kis_quote2_snapshot_v1', market_code='J', source_endpoint='inquire-price-2',
                       raw=raw)
        connection.execute(Risk.__table__.insert().values(
            id=9, symbol_id=7, created_at=datetime.fromisoformat(captured), updated_at=datetime.fromisoformat(captured),
            market_date=date(2026, 7, 23), snapshot_payload=payload, is_trade_halted=False,
            captured_at=datetime.fromisoformat('2026-07-23T18:59:20+09:00'),
        ))
        connection.commit()
        yield instance, histories, worker, connection, payload


def test_forecast_uses_only_corroborated_close_from_rotated_historical_batch(july_batch):
    from datetime import datetime
    from app.db_models import DailyMarketRiskSnapshot as Risk
    instance, histories, worker, connection, payload = july_batch
    evidence = build(instance)
    assert evidence['005930']['status'] == 'available'
    assert 'pykrx_20260723_ohlc_kis_verified_v1' in evidence['005930']['input_sources']
    assert 101 in worker.call_args.args[0]['series'][0]['values']
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {}
    payload['raw']['stck_hgpr'] = '107'
    connection.execute(Risk.__table__.update().values(
        snapshot_payload=payload, updated_at=datetime.fromisoformat('2026-07-24T03:00:00+09:00'),
    ))
    connection.commit()
    assert build(instance)['005930']['status'] == 'unavailable'
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {'005930': 'forecast_source_unavailable'}
    worker.assert_called_once()


def test_halted_projection_requires_previous_session_and_strict_cutoff(july_batch):
    from datetime import datetime
    from app.db_models import DailyMarketRiskSnapshot as Risk, DailyPriceBar as Bar

    instance, histories, worker, connection, payload = july_batch
    halted = dict(open_price=0, high_price=0, low_price=100, close_price=0, volume=0, turnover=0)
    next(r for r in histories['005930'] if r['trade_date'] == '2026-07-23').update(halted)
    connection.execute(Bar.__table__.update().values(**halted))
    payload['raw'].update(trht_yn='Y', stck_prpr='100', stck_hgpr='0', stck_lwpr='0', stck_oprc='0',
                          acml_vol='0', acml_tr_pbmn='0')
    connection.execute(Risk.__table__.update().values(
        is_trade_halted=True, snapshot_payload=payload, updated_at=datetime.fromisoformat('2026-07-24T03:00:00+09:00'),
    ))
    connection.commit()
    assert build(instance)['005930']['reason'] == 'invalid_close_price'
    connection.execute(Bar.__table__.insert().values(
        id=10, symbol_id=7, trade_date=date(2026, 7, 22), source='pykrx', close_price=100,
        captured_at=datetime.fromisoformat('2026-07-22T12:00:00+09:00'),
    ))
    connection.commit()
    evidence = build(instance)
    assert evidence['005930']['status'] == 'available'
    assert worker.call_args.args[0]['series'][0]['values'] == [100] * 128
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {}
    for changes in ({'close_price': 101}, {'close_price': 100, 'captured_at': datetime.fromisoformat(CUTOFF)}):
        connection.execute(Bar.__table__.update().where(Bar.id == 10).values(**changes))
        connection.commit()
        assert build(instance)['005930']['reason'] == 'invalid_close_price'
    worker.assert_called_once()


@pytest.mark.parametrize('run', [None, 393])
def test_orphaned_or_relabelled_bad_candle_is_not_a_forecast_input(july_batch, run):
    from app.db_models import DailyPriceBar as Bar

    instance, histories, worker, connection, _ = july_batch
    connection.execute(Bar.__table__.update().values(eod_run_id=run))
    connection.commit()
    assert build(instance)['005930']['reason'] == 'invalid_close_price'
    worker.assert_not_called()


def test_historical_decisions_keep_their_original_source_fence(july_batch, monkeypatch):
    instance, histories, worker, connection, _ = july_batch
    # Reproduce the historical reader before it knew about the recovery batch.
    with monkeypatch.context() as original:
        original.setattr(service, 'project_closes', lambda *args: None)
        legacy = build(instance)
    assert legacy['005930']['status'] == 'available'
    assert 98 in worker.call_args.args[0]['series'][0]['values']
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=legacy, knowledge_cutoff_at=CUTOFF,
    ) == {}
    assert build(instance)['005930']['input_fingerprint'] != legacy['005930']['input_fingerprint']
    assert worker.call_count == 2


@pytest.mark.parametrize('field, value', [
    ('market_code', 'NX'), ('source_endpoint', 'inquire-price'), ('source', 'unknown'), ('is_trade_halted', True),
    ('captured_at', '2026-07-23T12:00:00+09:00'), ('updated_at', CUTOFF),
    ('stck_prpr', '100'), ('stck_oprc', '99'), ('stck_lwpr', '97'), ('acml_vol', '0'),
    ('stck_shrn_iscd', '000660'), ('stck_bsop_date', '20260722'),
])
def test_uncorroborated_rotation_cannot_affect_healthy_neighbors(july_batch, field, value):
    from datetime import datetime
    from app.db_models import DailyMarketRiskSnapshot as Risk

    instance, histories, worker, connection, payload = july_batch
    histories['000660'] = price_bars()
    if hasattr(Risk, field):
        update = {field: datetime.fromisoformat(value) if field.endswith('_at') else value}
    else:
        payload['raw'][field] = value
        update = {'snapshot_payload': payload}
    update.setdefault('updated_at', datetime.fromisoformat('2026-07-24T03:00:00+09:00'))
    connection.execute(Risk.__table__.update().values(**update))
    connection.commit()
    result = build(instance, ['005930', '000660'])
    assert result['005930']['status'] == 'unavailable'
    assert result['000660']['status'] == 'available'
    assert [row['symbol'] for row in worker.call_args.args[0]['series']] == ['000660']


def test_malformed_source_list_cannot_break_neighbor_revalidation(configured):
    instance, histories, _, _ = configured
    histories['000660'] = price_bars()
    evidence = build(instance, ['005930', '000660'])
    bad = evidence['000660']
    bad['input_sources'] = None
    bad.pop('evidence_fingerprint')
    bad['evidence_fingerprint'] = service._fingerprint(bad)
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
    ) == {'000660': 'invalid_forecast_evidence'}


def test_projection_uses_only_evidence_matching_the_dispatch_cutoff(july_batch):
    instance, histories, worker, _, _ = july_batch
    histories['000660'] = price_bars()
    earlier = build(instance, ['000660'], cutoff='2026-11-06T13:59:59+00:00')
    projected = build(instance)
    for evidence in (earlier | projected, projected | earlier):
        assert instance.validate_evidence(
            market_date=MARKET_DATE, evidence_by_symbol=evidence, knowledge_cutoff_at=CUTOFF,
        ) == {'000660': 'forecast_cutoff_mismatch'}
    assert worker.call_count == 2


def test_factors_and_technical_inputs_share_proven_ohlc_without_rewriting_source(july_batch):
    from app import market_data_store as store
    from app.eod.technical_snapshots import DailyTechnicalSnapshotService
    from app.forecast_context.close_projection import SESSION, SOURCE
    from app.signals.low_risk_factor import build_close_series_from_bars
    from app.signals.beta_factor import build_simple_return_series_from_bars
    from app.db_models import DailyPriceBar as Bar
    from datetime import datetime

    _, _, _, connection, _ = july_batch
    connection.execute(Bar.__table__.insert().values(
        id=10, symbol_id=7, trade_date=date(2026, 7, 24), source='pykrx', close_price=103,
        open_price=102, high_price=104, low_price=100, volume=100, turnover=10300,
        captured_at=datetime.fromisoformat('2026-07-24T20:00:00+09:00'),
    ))
    connection.commit()
    rows = store.load_recent_price_bars_by_symbol(
        market_date='2026-07-24', symbols=['005930'], history_days=121,
    )['005930']
    assert [rows[1][k] for k in ('open_price', 'high_price', 'low_price', 'close_price')] == [98, 106, 96, 101]
    assert rows[1]['turnover'] == 25000 and rows[1]['source'] == SOURCE
    assert build_close_series_from_bars(rows) == [101.0, 103.0]
    assert build_simple_return_series_from_bars(rows) == {'2026-07-24': round(103 / 101 - 1, 6)}
    one = store.load_recent_price_bars_by_symbol(
        market_date=SESSION, symbols=['005930', *[str(i) for i in range(101)]], history_days=1,
    )['005930']
    assert one == rows[1:]
    raw = store.load_daily_bars_for_symbol('005930', end_date=SESSION)
    assert raw[0]['close_price'] == 98 and raw[0]['turnover'] == 24500
    with pytest.MonkeyPatch.context() as patch:
        from app.eod import technical_snapshots as technical
        write = Mock(return_value={'successful_symbols': ['005930'], 'scope_finalization': {}})
        patch.setattr(technical, 'replace_daily_technical_snapshots_exact_scope', write)
        DailyTechnicalSnapshotService().rebuild_for_market_date(market_date=SESSION.isoformat(), symbols=['005930'])
        assert write.call_args.kwargs['rows'][0]['close_price'] == 101


def test_unproven_price_stops_the_history_without_stitching_across_a_gap(july_batch):
    from app import market_data_store as store
    from app.db_models import DailyMarketRiskSnapshot as Risk, DailyPriceBar as Bar
    from datetime import datetime

    _, _, _, connection, payload = july_batch
    for ordinal, day in enumerate((22, 24), 10):
        connection.execute(Bar.__table__.insert().values(
            id=ordinal, symbol_id=7, trade_date=date(2026, 7, day), source='pykrx', close_price=100,
            captured_at=datetime.fromisoformat(f'2026-07-{day}T18:00:00+09:00'),
        ))
    payload['raw']['stck_prpr'] = '999'
    connection.execute(Risk.__table__.update().values(snapshot_payload=payload))
    connection.commit()
    bars = store.load_recent_price_bars_by_symbol(
        market_date='2026-07-24', symbols=['005930'], history_days=121,
    )['005930']
    assert [r['trade_date'] for r in bars] == ['2026-07-24']


def test_different_volume_never_invents_regular_session_turnover(july_batch):
    from datetime import datetime
    from app import market_data_store as store
    from app.db_models import DailyMarketRiskSnapshot as Risk
    from app.signals.pykrx_risk_filters import LowLiquidityRuleConfig, PykrxRiskFilterService

    _, _, _, connection, payload = july_batch
    payload['raw']['acml_vol'] = '251'
    connection.execute(Risk.__table__.update().values(
        snapshot_payload=payload, updated_at=datetime.fromisoformat('2026-07-24T03:00:00+09:00'),
    ))
    connection.commit()
    rows = store.load_recent_price_bars_by_symbol(
        market_date='2026-07-23', symbols=['005930'], history_days=1,
    )['005930']
    assert rows[0]['turnover'] is None
    assert rows[0]['close_price'] == 101
    result = PykrxRiskFilterService()._build_low_liquidity_payload(
        bars=rows, current_bar=rows[0], market_date_iso='2026-07-23', liquidity_rule=LowLiquidityRuleConfig(lookback_days=1),
    )
    assert result['available'] is False and result['reason'] == 'missing_turnover'


def test_a_zero_reference_close_outside_july_cannot_become_a_return(july_batch):
    from datetime import datetime
    from app import market_data_store as store
    from app.db_models import DailyPriceBar as Bar
    from app.signals.momentum_factor import build_daily_momentum_factor_rows

    _, _, _, connection, _ = july_batch
    for number, day in enumerate((21, 24, 25, 26, 27, 28)):
        connection.execute(Bar.__table__.insert().values(
            id=20 + number, symbol_id=7, trade_date=date(2026, 8, day), source='pykrx',
            open_price=0, high_price=0, low_price=0, volume=0, turnover=0,
            close_price=0 if number == 0 else 100,
            captured_at=datetime.fromisoformat('2026-08-30T18:00:00+09:00'),
        ))
    connection.commit()
    observations = store.load_recent_price_bars_by_symbol(
        market_date='2026-08-28', symbols=['005930'], history_days=121,
    )
    assert len(observations['005930']) == 5
    [item] = build_daily_momentum_factor_rows(market_date='2026-08-28', price_histories=observations)
    assert item['return_5d'] is None


@pytest.mark.parametrize('observed_at', ['2026-07-28T18:00:00+09:00', '2026-07-28T08:01:00+09:00'])
def test_a_proven_new_reference_price_after_a_halt_never_looks_like_a_gain(july_batch, monkeypatch, observed_at):
    from datetime import datetime
    from app import market_data_store as store
    from app.db_models import DailyMarketRiskSnapshot as Risk, DailyPriceBar as Bar

    instance, histories, _, connection, _ = july_batch
    suspension = dict(open_price=0, high_price=0, low_price=0, close_price=100, volume=0, turnover=0)
    resumed = dict(open_price=990, high_price=1040, low_price=940, close_price=960, volume=100, turnover=97000)
    for day, prices in ((27, suspension), (28, resumed)):
        captured = f'2026-07-{day}T18:00:00+09:00'
        row = next(r for r in histories['005930'] if r['trade_date'] == captured[:10])
        row.update(**prices, captured_at=captured)
        connection.execute(Bar.__table__.insert().values(
            **prices, id=day, symbol_id=7, trade_date=date(2026, 7, day), source='pykrx',
            captured_at=datetime.fromisoformat(captured),
        ))
    stamp = datetime.fromisoformat(captured)
    raw = dict(trht_yn='N', stck_prdy_clpr='100', stck_sdpr='1000', stck_prpr='960')
    connection.execute(Risk.__table__.insert().values(
        id=11, symbol_id=7, created_at=stamp, updated_at=stamp, market_date=stamp.date(), is_trade_halted=False,
        captured_at=datetime.fromisoformat(observed_at), snapshot_payload=dict(feature_version='kis_quote2_snapshot_v1', market_code='J',
                                                source_endpoint='inquire-price-2', raw=raw),
    ))
    connection.commit()
    assert len(store.load_recent_price_bars_by_symbol(
        market_date='2026-07-28', symbols=['005930'], history_days=120,
    )['005930']) == 1
    assert build(instance)['005930']['reason'] == 'insufficient_price_history'
    monkeypatch.setattr(settings, 'timesfm_min_context_length', 32)
    trimmed = build(instance)
    assert trimmed['005930']['input_start_date'] == '2026-07-28'
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=trimmed, knowledge_cutoff_at=CUTOFF,
    ) == {}
    connection.execute(Risk.__table__.update().where(Risk.id == 11).values(
        updated_at=datetime.fromisoformat(CUTOFF),
    ))
    connection.commit()
    assert build(instance)['005930']['status'] == 'available'


def test_resume_after_projected_halt_replays_the_same_window(july_batch, monkeypatch):
    from datetime import datetime
    from app.db_models import DailyMarketRiskSnapshot as Risk, DailyPriceBar as Bar

    instance, histories, _, connection, payload = july_batch
    halt = dict(open_price=0, high_price=0, low_price=100, close_price=0, volume=0, turnover=0)
    by_date = {row['trade_date']: row for row in histories['005930']}
    by_date['2026-07-23'].update(halt)
    connection.execute(Bar.__table__.update().values(**halt))
    connection.execute(Bar.__table__.insert().values(
        id=10, symbol_id=7, trade_date=date(2026, 7, 22), source='pykrx', close_price=100,
        captured_at=datetime.fromisoformat('2026-07-22T18:00:00+09:00'),
    ))
    payload['raw'].update(trht_yn='Y', stck_prpr='100', stck_hgpr='0', stck_lwpr='0', stck_oprc='0',
                          acml_vol='0', acml_tr_pbmn='0')
    connection.execute(Risk.__table__.update().values(
        is_trade_halted=True, snapshot_payload=payload, updated_at=datetime.fromisoformat('2026-07-24T03:00:00+09:00'),
    ))
    stamp = datetime.fromisoformat('2026-07-24T18:00:00+09:00')
    by_date['2026-07-24'].update(close_price=960, volume=100, captured_at=stamp.isoformat())
    raw = dict(trht_yn='N', stck_prdy_clpr='100', stck_sdpr='1000', stck_prpr='960')
    connection.execute(Risk.__table__.insert().values(
        id=11, symbol_id=7, created_at=stamp, updated_at=stamp, market_date=stamp.date(), is_trade_halted=False,
        captured_at=stamp, snapshot_payload=dict(payload, raw=raw),
    ))
    connection.commit()
    monkeypatch.setattr(settings, 'timesfm_min_context_length', 32)
    trimmed = build(instance)
    assert trimmed['005930']['input_start_date'] == '2026-07-24'
    assert instance.validate_evidence(
        market_date=MARKET_DATE, evidence_by_symbol=trimmed, knowledge_cutoff_at=CUTOFF,
    ) == {}


def test_ex_rights_window_keeps_earlier_evidence_and_checks_new_proof(july_batch, monkeypatch):
    from datetime import datetime
    from app.db_models import DailyPykrxEnrichmentRow as Sector

    instance, histories, worker, connection, _ = july_batch
    connection.exec_driver_sql('CREATE TEMP TABLE daily_pykrx_enrichment_rows AS '
                               'SELECT * FROM daily_pykrx_enrichment_rows WITH NO DATA')
    for day in (27, 28):
        next(r for r in histories['005930'] if r['trade_date'] == f'2026-07-{day}')['volume'] = 100
    original = build(instance)
    for day, price, change, pct in ((27, 17300, 0, 0), (28, 16500, 20, 0.12)):
        stamp = datetime.fromisoformat(f'2026-07-{day}T19:00:00+09:00')
        connection.execute(Sector.__table__.insert().values(
            id=day, symbol_id=7, market_date=stamp.date(), market='KOSPI', scope_key='005930',
            category='sector_classification', scope_type='symbol', captured_at=stamp, created_at=stamp,
            updated_at=stamp, payload=dict(market='KOSPI', close_price=price, change=change, change_pct=pct),
        ))
    connection.commit()
    assert build(instance)['005930']['reason'] == 'insufficient_price_history'
    worker.assert_called_once()
    monkeypatch.setattr(settings, 'timesfm_min_context_length', 32)
    trimmed = build(instance)
    assert trimmed['005930']['input_start_date'] == '2026-07-28'

    def validate(data):
        return instance.validate_evidence(market_date=MARKET_DATE, evidence_by_symbol=data, knowledge_cutoff_at=CUTOFF)

    assert validate(original) == validate(trimmed) == {}
    connection.execute(Sector.__table__.update().where(Sector.id == 28).values(updated_at=datetime.fromisoformat(CUTOFF)))
    connection.commit()
    assert validate(trimmed) == {'005930': 'forecast_source_changed'}
    assert build(instance)['005930']['input_fingerprint'] == original['005930']['input_fingerprint']
