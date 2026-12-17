from datetime import date, datetime

import pytest
from sqlalchemy.orm import sessionmaker

from app import db, market_data_store as store
from app.db_models import DailyMarketRiskSnapshot, DailyPriceBar, Symbol


@pytest.fixture
def july_prices(monkeypatch):
    with db.isolated_engine.connect() as connection:
        for table in ('symbols', 'daily_price_bars', 'daily_technical_snapshots',
                      'daily_action_summaries', 'daily_trending_ranks', 'daily_market_risk_snapshots',
                      'daily_pykrx_enrichment_rows'):
            connection.exec_driver_sql(f'CREATE TEMP TABLE {table} AS SELECT * FROM {table} WITH NO DATA')
        connection.exec_driver_sql(
            'ALTER TABLE daily_trending_ranks ALTER COLUMN id SET NOT NULL, '
            'ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY'
        )
        monkeypatch.setattr(db, 'SessionLocal', sessionmaker(bind=connection))
        connection.execute(Symbol.__table__.insert().values(id=7, symbol='005930', market='KOSPI', name_ko='fixture'))
        for day, values in ((22, (99, 100, 98, 100)), (23, (106, 95, 105, 98)),
                            (24, (115, 126, 115, 126)), (27, (126, 130, 125, 126))):
            opening, high, low, close = values
            connection.execute(DailyPriceBar.__table__.insert().values(
                id=day, symbol_id=7, trade_date=date(2026, 7, day), eod_run_id=394 if day == 23 else 400,
                open_price=opening, high_price=high, low_price=low, close_price=close, source='pykrx',
                volume=100, turnover=close * 100,
                captured_at=datetime.fromisoformat(f'2026-07-{day}T18:00:00+09:00'),
            ))
        receipt = datetime.fromisoformat('2026-07-24T03:00:00+09:00')
        raw = dict(trht_yn='N', stck_prpr='105', stck_oprc='98', stck_hgpr='106', stck_lwpr='95',
                   acml_vol='101', acml_tr_pbmn='10500')
        connection.execute(DailyMarketRiskSnapshot.__table__.insert().values(
            id=9, symbol_id=7, market_date=date(2026, 7, 23), created_at=receipt, updated_at=receipt,
            captured_at=datetime.fromisoformat('2026-07-23T18:59:20+09:00'),
            snapshot_payload=dict(feature_version='kis_quote2_snapshot_v1', market_code='J',
                                  source_endpoint='inquire-price-2', raw=raw),
        ))
        connection.commit()
        yield connection


def rank(day):
    market_date = date(2026, 7, day)
    store.compute_and_persist_daily_trending_ranks(
        market_date=market_date, periods=['1d'], symbols=['005930'], authoritative_scope=True,
    )
    return store.load_trending_stocks(market_date=market_date, period='1d', direction='both')


def test_one_day_rank_uses_the_proven_candle_in_both_price_and_technical_payloads(july_prices):
    [item] = rank(23)
    assert item['metric']['value'] == 5.0
    assert item['price'] == dict(
        open_price=98, high_price=106, low_price=95, close_price=105, previous_close_price=100,
        change=5, change_pct=5.0, volume=100, turnover=None, source='pykrx_20260723_ohlc_kis_verified_v1',
        captured_at='2026-07-23T18:00:00+00:00',
    )
    assert item['technical']['close_price'] == 105


def test_next_session_uses_proven_previous_close_and_its_own_ohlcv(july_prices):
    [item] = rank(24)
    assert item['metric']['value'] == 20.0
    assert item['price']['open_price'] == 115
    assert item['price']['close_price'] == 126
    assert item['price']['previous_close_price'] == 105
    assert item['price']['turnover'] == 12600
    assert item['price']['source'] == 'pykrx'


@pytest.mark.parametrize('day', [23, 24])
def test_unproven_incident_never_falls_back_to_raw_prices(july_prices, day):
    july_prices.execute(DailyMarketRiskSnapshot.__table__.delete())
    july_prices.commit()
    assert rank(day) == []


def test_orphaned_rotated_bar_is_never_used_for_ranking_and_remains_auditable(july_prices):
    from app.internal.daily_input_integrity import _load

    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 23).values(eod_run_id=None))
    july_prices.commit()
    assert rank(23) == []
    assert rank(24) == []
    assert '005930' in _load(date(2026, 7, 24), None)[1]


def test_no_fallback_to_a_symbols_older_bar_on_the_next_session(july_prices):
    # Another symbol traded on the 23rd, so the global previous session still exists.
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 23).values(symbol_id=8))
    july_prices.commit()
    assert rank(24) == []


def test_proof_lookup_outage_preserves_the_prior_ranking(july_prices, monkeypatch):
    before = rank(23)

    def unavailable(**kwargs):
        raise RuntimeError('temporary outage')

    monkeypatch.setattr(store, 'load_recent_price_bars_by_symbol', unavailable)
    with pytest.raises(RuntimeError, match='temporary outage'):
        rank(23)
    assert store.load_trending_stocks(market_date='2026-07-23', period='1d', direction='both') == before


def test_unrelated_session_does_not_recheck_historical_evidence(july_prices, monkeypatch):
    def unexpected(**kwargs):
        pytest.fail('unrelated session cannot depend on historical proof')

    monkeypatch.setattr(store, 'load_recent_price_bars_by_symbol', unexpected)
    [item] = rank(27)
    assert item['price']['previous_close_price'] == 126
    assert item['metric']['value'] == 0


@pytest.mark.parametrize(('day', 'expected'), [(23, 5.0), (24, 20.0)])
def test_market_breadth_projects_the_whole_market_before_ranking_a_subset(july_prices, day, expected):
    # The requested peer gains 3% then 25%. The other symbol gains 5% then 20%.
    july_prices.execute(Symbol.__table__.insert().values(id=8, symbol='000660', market='KOSPI', name_ko='peer'))
    for session, close in ((22, 10000), (23, 10300), (24, 12875)):
        july_prices.execute(DailyPriceBar.__table__.insert().values(
            id=100 + session, symbol_id=8, trade_date=date(2026, 7, session), eod_run_id=400,
            open_price=close, high_price=close, low_price=close, close_price=close,
            source='pykrx', volume=10, turnover=close * 10,
            captured_at=datetime.fromisoformat(f'2026-07-{session}T18:00:00+09:00'),
        ))
    july_prices.commit()
    [peer] = store.load_daily_market_relative_contexts(market_date=date(2026, 7, day), symbols=['000660'])
    assert peer['breadth']['up_count'] == 2
    assert peer['relative_strength']['return_population'] == 2
    assert peer['relative_strength']['return_rank'] == (2 if day == 23 else 1)
    [item] = store.load_daily_market_relative_contexts(market_date=date(2026, 7, day), symbols=['005930'])
    assert item['relative_strength']['return_pct'] == expected


def test_unverified_prior_close_and_zero_current_close_cannot_produce_a_return(july_prices):
    july_prices.execute(DailyMarketRiskSnapshot.__table__.delete())
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 27).values(close_price=0))
    july_prices.commit()
    for day in (23, 27):
        [item] = store.load_daily_market_relative_contexts(market_date=date(2026, 7, day), symbols=['005930'])
        assert item['status'] == 'unavailable'
        assert item['breadth'] is None
    [next_day] = store.load_daily_market_relative_contexts(market_date='2026-07-24', symbols=['005930'])
    assert next_day['status'] == 'partial'
    assert next_day['breadth']['missing_previous_close_count'] == 1
    assert next_day['relative_strength']['return_pct'] is None
    assert next_day['relative_strength']['return_population'] == 0


@pytest.mark.parametrize(('day', 'close'), [(24, 0), (24, -1), (27, 0), (27, -1)])
def test_nonpositive_session_closes_never_enter_rank_or_breadth(july_prices, day, close):
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == day).values(close_price=close))
    july_prices.commit()
    assert rank(27) == []
    [item] = store.load_daily_market_relative_contexts(market_date='2026-07-27', symbols=['005930'])
    assert not (item['relative_strength'] or {}).get('return_rank')


def _record_halt(connection, stamp, close, **overrides):
    raw = {'trht_yn': 'Y', 'stck_prpr': str(close), 'stck_oprc': '0', 'acml_vol': '0', **overrides}
    connection.execute(DailyMarketRiskSnapshot.__table__.insert().values(
        id=12, symbol_id=7, market_date=stamp.date(), is_trade_halted=True,
        captured_at=stamp, created_at=stamp, updated_at=stamp,
        snapshot_payload={
            'feature_version': 'kis_quote2_snapshot_v1', 'market_code': 'J',
            'source_endpoint': 'inquire-price-2', 'raw': raw,
        },
    ))


def test_reference_change_on_resumption_does_not_create_a_gain(july_prices):
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 24).values(
        open_price=0, high_price=0, low_price=0, close_price=100, volume=0, turnover=0,
    ))
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 27).values(
        open_price=990, high_price=1040, low_price=940, close_price=960, volume=100, turnover=97000,
    ))
    stamp = datetime.fromisoformat('2026-07-27T18:00:00+09:00')
    raw = dict(trht_yn='N', stck_prdy_clpr='100', stck_sdpr='1000', stck_prpr='960')
    july_prices.execute(DailyMarketRiskSnapshot.__table__.insert().values(
        id=11, symbol_id=7, market_date=stamp.date(), captured_at=stamp, created_at=stamp, updated_at=stamp,
        snapshot_payload=dict(feature_version='kis_quote2_snapshot_v1', market_code='J',
                              source_endpoint='inquire-price-2', raw=raw),
    ))
    july_prices.commit()
    assert rank(27) == []
    [item] = store.load_daily_market_relative_contexts(market_date=stamp.date(), symbols=['005930'])
    assert item['breadth']['up_count'] == 0
    assert item['relative_strength']['return_pct'] is None
    assert item['relative_strength']['return_rank'] is None


def test_unchanged_reference_after_a_halt_keeps_a_comparable_return(july_prices):
    # A sector break cannot override a verified KIS resumption after a zero-volume session.
    _record_sector_break(july_prices)
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 24).values(
        open_price=0, high_price=0, low_price=0, close_price=120, volume=0, turnover=0,
    ))
    _record_halt(july_prices, datetime.fromisoformat('2026-07-24T18:00:00+09:00'), 120)
    july_prices.commit()
    assert not rank(27)

    stamp = datetime.fromisoformat('2026-07-27T18:00:00+09:00')
    raw = dict(trht_yn='N', stck_prdy_clpr='120', stck_sdpr='120', stck_prpr='126')
    july_prices.execute(DailyMarketRiskSnapshot.__table__.insert().values(
        id=11, symbol_id=7, market_date=stamp.date(), captured_at=stamp, created_at=stamp, updated_at=stamp,
        snapshot_payload=dict(feature_version='kis_quote2_snapshot_v1', market_code='J',
                              source_endpoint='inquire-price-2', raw=raw),
    ))
    july_prices.commit()
    [ranked] = rank(27)
    assert ranked['metric']['value'] == 5.0
    [item] = store.load_daily_market_relative_contexts(market_date=stamp.date(), symbols=['005930'])
    assert item['breadth']['up_count'] == 1
    assert item['relative_strength']['return_pct'] == 5.0


def test_market_wide_resumptions_use_bounded_parameters_and_exact_pairs(july_prices):
    from sqlalchemy import event

    from app.market.price_basis import trim_reference_resets

    stamp = datetime.fromisoformat('2026-07-27T18:00:00+09:00')
    july_prices.execute(Symbol.__table__.insert().values(id=8, symbol='000660', market='KOSPI', name_ko='peer'))
    raw = {'trht_yn': 'N', 'stck_prdy_clpr': '100', 'stck_sdpr': '1000', 'stck_prpr': '960'}
    for symbol_id in (7, 8):
        july_prices.execute(
            DailyMarketRiskSnapshot.__table__.insert().values(
                id=10 + symbol_id,
                symbol_id=symbol_id,
                market_date=stamp.date(),
                is_trade_halted=False,
                captured_at=stamp,
                created_at=stamp,
                updated_at=stamp,
                snapshot_payload={
                    'feature_version': 'kis_quote2_snapshot_v1',
                    'market_code': 'J',
                    'source_endpoint': 'inquire-price-2',
                    'raw': raw,
                },
            )
        )
    july_prices.commit()

    def history(day='2026-07-27'):
        return [
            {
                'trade_date': day,
                'volume': 100,
                'close_price': 960,
                'source': 'pykrx',
                'captured_at': stamp.isoformat(),
            },
            {'trade_date': '2026-07-24', 'volume': 0, 'open_price': 0, 'close_price': 100},
        ]

    # The peer has a valid snapshot only on a different symbol's resumption date.
    histories = {str(s): history() for s in range(100000, 100484)}
    histories.update({'005930': history(), '000660': history('2026-07-28')})
    reads = []

    @event.listens_for(july_prices, 'before_cursor_execute')
    def capture(conn, cursor, statement, parameters, context, executemany):
        if 'daily_market_risk_snapshots' in statement:
            reads.append(len(parameters))

    trim_reference_resets(histories, list(histories), datetime.fromisoformat('2026-07-29T08:00:00+09:00'))
    assert len(histories['005930']) == 1 and histories['005930'][0]['close_proof']['risk_id'] == 17
    assert len(histories['000660']) == 2
    assert len(reads) == 1 and reads[0] < 20


def test_factor_recovery_requires_exact_stored_prices_and_no_output(july_prices):
    from app.eod.pykrx_backfill import _unpublished_factor_inputs_match

    july_prices.exec_driver_sql('CREATE TEMP TABLE daily_momentum_factor_results (market_date date)')
    july_prices.commit()
    args = {'market_date': '2026-07-27', 'eod_id': 400, 'symbols': ['005930']}
    assert _unpublished_factor_inputs_match(**args)
    assert not _unpublished_factor_inputs_match(**{**args, 'eod_id': 401})
    assert not _unpublished_factor_inputs_match(**{**args, 'symbols': ['000660']})
    july_prices.exec_driver_sql("INSERT INTO daily_momentum_factor_results VALUES ('2026-07-27')")
    july_prices.commit()
    assert not _unpublished_factor_inputs_match(**args)


def test_confirmed_halt_needs_a_reference_before_comparing_the_resumed_bar(july_prices, monkeypatch):
    from app.db_models import DailyTechnicalSnapshot
    from app.eod.action_summaries import DailyActionSummaryService
    from app.eod.technical_snapshots import DailyTechnicalSnapshotService
    from app.market.session import KRX_EXCHANGE_CALENDAR

    stamp = datetime.fromisoformat('2026-12-15T20:30:00+09:00')
    sessions = KRX_EXCHANGE_CALENDAR.sessions_in_range('2026-11-10', '2026-12-16')[-21:]
    for index, session in enumerate(sessions):
        close = 644 if index == 0 else 599
        opening, high, low, volume = close, close, close, 100
        if index == 19:
            opening = high = low = volume = 0
        if index == 20:
            opening, high, low, close, volume = 3615, 4695, 3320, 4695, 216247
        july_prices.execute(DailyPriceBar.__table__.insert().values(
            id=100 + index, symbol_id=7, trade_date=session.date(), source='pykrx',
            open_price=opening, high_price=high, low_price=low, close_price=close, volume=volume,
            turnover=close * volume, captured_at=datetime.combine(session.date(), stamp.timetz()),
        ))
    _record_halt(july_prices, stamp, 599)
    july_prices.commit()
    monkeypatch.setattr(store, '_utcnow', lambda: datetime.fromisoformat('2026-12-16T20:31:00+09:00'))

    day = '2026-12-16'
    bars = store.load_daily_bars_for_symbol('005930', end_date=day, limit=21, for_derived=True)
    technical = DailyTechnicalSnapshotService().compute_snapshot(
        symbol='005930', market_date=day, bars=bars,
    )
    assert (technical.return_5d, technical.return_20d, technical.volume_ratio_20d) == (None, None, None)
    assert technical.signal_payload['price_bar_context']['gap']['reliable'] is False
    assert technical.close_price == 4695
    assert bars[-1]['source'] == 'pykrx' and 'close_proof' not in bars[-1]
    action = DailyActionSummaryService().compute_summary(technical.to_row())
    assert (action.signal_score, action.bias_direction) == (0, 'neutral')
    row = technical.to_row()
    row.pop('symbol')
    july_prices.execute(DailyTechnicalSnapshot.__table__.insert().values(id=8, symbol_id=7, **row))
    july_prices.commit()
    result = store.compute_and_persist_daily_trending_ranks(
        market_date=day, periods=['1d', '5d', '20d'], symbols=['005930'], authoritative_scope=True,
    )
    assert result['trending_ranks_persisted'] == 0
    assert len(store.load_daily_bars_for_symbol('005930', end_date=day, limit=21)) == 21


@pytest.mark.parametrize('overrides', [
    None, {'trht_yn': 'N'}, {'stck_prpr': '119'}, {'stck_shrn_iscd': '000660'}, {'stck_bsop_date': '20260723'},
])
def test_zero_volume_without_corroborated_halt_does_not_break_history(july_prices, overrides):
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 24).values(
        open_price=0, high_price=0, low_price=0, close_price=120, volume=0, turnover=0,
    ))
    if overrides:
        _record_halt(july_prices, datetime.fromisoformat('2026-07-24T18:00:00+09:00'), 120, **overrides)
    july_prices.commit()
    [ranked] = rank(27)
    assert ranked['metric']['value'] == 5.0


def test_after_close_update_cannot_turn_an_intraday_halt_into_close_evidence(july_prices):
    july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == 24).values(
        open_price=0, high_price=0, low_price=0, close_price=120, volume=0, turnover=0,
    ))
    _record_halt(july_prices, datetime.fromisoformat('2026-07-24T10:00:00+09:00'), 120)
    july_prices.execute(DailyMarketRiskSnapshot.__table__.update().where(DailyMarketRiskSnapshot.id == 12).values(
        updated_at=datetime.fromisoformat('2026-07-24T20:00:00+09:00'),
    ))
    july_prices.commit()

    [ranked] = rank(27)
    assert ranked['metric']['value'] == 5.0


def test_ex_rights_does_not_create_a_reliable_gap_or_a_loss(july_prices):
    from app.db_models import DailyPykrxEnrichmentRow
    from app.eod.technical_snapshots import DailyTechnicalSnapshotService

    # Regular-session closes and the sector feed's closes can legitimately differ.
    # The reference changed from 2420 to 1874 even though both sessions traded.
    for day, close, sector, change, pct in ((24, 2380, 2420, -75, -3.01), (27, 1999, 1983, 109, 5.82)):
        stamp = datetime.fromisoformat(f'2026-07-{day}T18:00:00+09:00')
        july_prices.execute(DailyPriceBar.__table__.update().where(DailyPriceBar.id == day).values(
            open_price=2050 if day == 27 else close, high_price=max(2050, close), low_price=close,
            close_price=close, turnover=close * 100,
        ))
        july_prices.execute(DailyPykrxEnrichmentRow.__table__.insert().values(
            id=day, symbol_id=7, market='KOSPI', market_date=stamp.date(), category='sector_classification',
            scope_key='005930', scope_type='symbol', captured_at=stamp, created_at=stamp, updated_at=stamp,
            payload=dict(market='KOSPI', close_price=sector, change=change, change_pct=pct),
        ))
    july_prices.commit()
    day = '2026-07-27'
    bars = store.load_daily_bars_for_symbol('005930', end_date=day, limit=2, for_derived=True)
    snapshot = DailyTechnicalSnapshotService().compute_snapshot(symbol='005930', market_date=day, bars=bars)
    assert snapshot.signal_payload['price_bar_context']['gap']['reliable'] is False
    assert [bar['close_price'] for bar in bars] == [1999]
    assert [bar['close_price'] for bar in store.load_daily_bars_for_symbol(
        '005930', end_date=day, limit=2,
    )] == [2380, 1999]
    assert rank(27) == []
    [item] = store.load_daily_market_relative_contexts(market_date=day, symbols=['005930'])
    assert item['relative_strength']['return_pct'] is None
    assert item['breadth']['down_count'] == 0


@pytest.mark.parametrize('prior_time,change,pct', [
    ('14:00', 10, 10.0),  # A later edit cannot turn an intraday quote into a closing price.
    ('18:00', -15, -12.0),  # Same basis in this series even though the regular close differs.
    ('18:00', 10, -12.0),  # The stated change disagrees with its percentage.
])
def test_unconfirmed_basis_change_keeps_comparable_bars(july_prices, prior_time, change, pct):
    from app.db_models import DailyPykrxEnrichmentRow as Sector

    for day, at, price, amount, rate in ((24, prior_time, 125, 0, 0), (27, '18:00', 110, change, pct)):
        stamp = datetime.fromisoformat(f'2026-07-{day}T{at}:00+09:00')
        july_prices.execute(Sector.__table__.insert().values(
            id=day, symbol_id=7, market='KOSPI', market_date=stamp.date(), category='sector_classification',
            scope_key='005930', scope_type='symbol', captured_at=stamp, created_at=stamp, updated_at=stamp.replace(hour=20),
            payload=dict(market='KOSPI', close_price=price, change=amount, change_pct=rate),
        ))
    july_prices.commit()
    [item] = rank(27)
    assert item['metric']['value'] == 0


def _record_sector_break(connection, *, late_day=None):
    from app.db_models import DailyPykrxEnrichmentRow as Sector

    for day, price, delta, next_day in ((24, 125, 0, 27), (27, 110, 10, 28)):
        stamp = datetime.fromisoformat(f'2026-07-{day}T18:00:00+09:00')
        updated = datetime.fromisoformat(f'2026-07-{next_day}T09:00:00+09:00') if day == late_day else stamp
        connection.execute(Sector.__table__.insert().values(
            id=day, symbol_id=7, market='KOSPI', market_date=stamp.date(), category='sector_classification',
            scope_key='005930', scope_type='symbol', captured_at=stamp, created_at=stamp, updated_at=updated,
            payload=dict(market='KOSPI', close_price=price, change=delta, change_pct=delta),
        ))
    connection.commit()


@pytest.mark.parametrize('late_day', [24, 27])
def test_late_sector_edit_cannot_change_a_historical_comparison(july_prices, monkeypatch, late_day):
    _record_sector_break(july_prices, late_day=late_day)
    for at in ('2026-07-27T21:00:00+09:00', '2026-07-29T12:00:00+09:00'):
        monkeypatch.setattr(store, '_utcnow', lambda at=at: datetime.fromisoformat(at))
        bars = store.load_recent_price_bars_by_symbol(market_date='2026-07-27', symbols=['005930'])
        assert [bar['trade_date'] for bar in bars['005930']] == ['2026-07-27', '2026-07-24']
        [item] = rank(27)
        assert item['metric']['value'] == 0
        [peer] = store.load_daily_market_relative_contexts(market_date='2026-07-27', symbols=['005930'])
        assert peer['relative_strength']['return_pct'] == 0


def test_sector_percentage_errors_emit_one_count_without_payloads(july_prices, caplog):
    from app.db_models import DailyPykrxEnrichmentRow as Sector
    from app.market.price_basis import sector_reference_breaks

    for day, price, delta, pct in ((24, 125, 0, 0), (27, 110, 10, -12), (28, 135, 15, 'NaN')):
        stamp = datetime.fromisoformat(f'2026-07-{day}T18:00:00+09:00')
        july_prices.execute(Sector.__table__.insert().values(
            id=day, symbol_id=7, market='KOSPI', market_date=stamp.date(), category='sector_classification',
            scope_key='005930', scope_type='symbol', captured_at=stamp, created_at=stamp, updated_at=stamp,
            payload=dict(market='KOSPI', close_price=price, change=delta, change_pct=pct),
        ))
    july_prices.commit()
    assert sector_reference_breaks(
        ['005930'], date(2026, 7, 24), date(2026, 7, 28), datetime.fromisoformat('2026-07-28T20:00:00+09:00'),
    ) == {}
    messages = [r.getMessage() for r in caplog.records if r.name == 'app.market.price_basis']
    assert messages == ['Ignored 2 PyKRX sector reference candidates with invalid change_pct']
