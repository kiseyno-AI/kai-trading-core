from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from app.external_news import session_capture as capture


DAY = date(2026, 12, 24)


def test_price_block_cannot_erase_the_evening_or_late_candidate_pass(tmp_path, monkeypatch):
    # The same service runs outside both the scheduled and explicit stage machines.
    scheduled = {'external_news_collect': 'blocked', 'market_risk_filter': 'partial'}
    monkeypatch.setattr(capture, '_stage_state', lambda day: scheduled)
    monkeypatch.setattr(capture, '_previous_targets', lambda day: ['000001', '000002'])
    eligible = Mock(return_value=['000002', '000003'])
    monkeypatch.setattr(capture, 'load_agent_feedback_eligible_symbols', eligible)
    service = SimpleNamespace(
        provider_status=lambda: {'enabled': True},
        collect_for_symbols=AsyncMock(side_effect=[
            {'items': [{'symbol': '000001', 'status': 'ok'}, {'symbol': '000002', 'status': 'ok'}]},
            {'items': [{'symbol': '000003', 'status': 'ok'}]},
        ]),
    )
    monkeypatch.setattr(capture, 'external_news_service', service)
    assert capture.capture_stock_news(DAY, directory=tmp_path)['scope'] == 'previous_candidates'
    eligible.assert_not_called()
    scheduled.update(market_risk_filter='completed', piotroski_filter='completed', composite_factors='completed')
    assert capture.capture_stock_news(DAY, directory=tmp_path)['scope'] == 'session_candidates'
    assert [c.kwargs['symbols'] for c in service.collect_for_symbols.await_args_list] == [
        ['000001', '000002'], ['000003'],
    ]
    for call in service.collect_for_symbols.await_args_list:
        assert call.kwargs['published_on'] == DAY
    capture.capture_stock_news(DAY, directory=tmp_path)
    assert service.collect_for_symbols.await_count == 2


def test_only_one_night_and_no_holiday_backfill():
    local = capture.SEOUL_TZ
    market = SimpleNamespace(state='CLOSED', is_trading_day=True)
    assert capture.capture_day(market, datetime(2026, 12, 24, 22, 29, tzinfo=local)) is None
    assert capture.capture_day(market, datetime(2026, 12, 24, 22, 30, tzinfo=local)) == DAY
    market.state, market.is_trading_day = 'HOLIDAY', False
    assert capture.capture_day(market, datetime(2026, 12, 25, 1, tzinfo=local)) == DAY
    assert capture.capture_day(market, datetime(2026, 12, 25, 4, tzinfo=local)) is None
    assert capture.capture_day(market, datetime(2026, 12, 25, 23, tzinfo=local)) is None
    assert capture.capture_day(market, datetime(2026, 12, 26, 1, tzinfo=local)) is None


def test_normal_collection_suppresses_search_and_failed_symbol_is_retried_alone(tmp_path, monkeypatch):
    state = dict.fromkeys(capture.PREREQUISITES, 'completed')
    monkeypatch.setattr(capture, '_stage_state', lambda _: state)
    monkeypatch.setattr(capture, 'load_agent_feedback_eligible_symbols',
                        lambda **kwargs: ['000001', '000002'])
    fetch = AsyncMock(side_effect=[
        {'items': [{'symbol': '000001', 'status': 'ok', 'fetched_count': 0},
                   {'symbol': '000002', 'status': 'failed'}]},
        {'items': [{'symbol': '000002', 'status': 'ok'}]},
    ])
    monkeypatch.setattr(capture, 'external_news_service', SimpleNamespace(
        provider_status=lambda: {'enabled': True}, collect_for_symbols=fetch,
    ))
    for status in ('running', 'completed'):
        state['external_news_collect'] = status
        capture.capture_stock_news(DAY, directory=tmp_path)
        fetch.assert_not_awaited()
    state['external_news_collect'] = 'blocked'
    assert capture.capture_stock_news(DAY, directory=tmp_path)['remaining'] == 1
    assert not capture.capture_stock_news(DAY, directory=tmp_path)['remaining']
    assert fetch.await_args.kwargs['symbols'] == ['000002']


def test_stock_capture_filters_publication_day_before_persisting(monkeypatch):
    import asyncio
    from app.external_news import service

    before = datetime(2026, 12, 23, 14, tzinfo=timezone.utc)
    start = datetime(2026, 12, 23, 15, tzinfo=timezone.utc)
    end = datetime(2026, 12, 24, 15, tzinfo=timezone.utc)
    items = [SimpleNamespace(published_at=t) for t in (None, before, start, end)]
    provider = SimpleNamespace(
        provider_name='fake', search_news=AsyncMock(return_value=items),
        status=lambda: SimpleNamespace(enabled=True, as_dict=lambda: {}),
    )
    monkeypatch.setattr(service, '_utcnow', lambda: end)
    monkeypatch.setattr(service, 'load_symbols', lambda **_: [{'symbol': '000001', 'name_ko': 'Test'}])
    persist = Mock(return_value={'inserted': 1})
    monkeypatch.setattr(service, 'persist_external_news_items', persist)
    asyncio.run(service.ExternalNewsService(provider=provider).collect_for_symbols(
        symbols=['000001'], published_on=DAY,
    ))
    assert persist.call_args.kwargs['items'] == [items[2]]


def test_capture_is_independent_of_daily_and_never_runs_on_trading_ticks(monkeypatch):
    from app.eod import runner

    instance = runner.EODBackgroundRunner()
    start = Mock()
    monkeypatch.setattr(instance, '_start_background_thread_step', start)
    monkeypatch.setattr(runner.settings, 'eod_auto_pykrx_enabled', True)
    monkeypatch.setattr(runner.settings, 'external_news_context_enabled', True)
    market = SimpleNamespace(state='CLOSED', is_trading_day=True)
    instance._start_stock_news_if_due(market, now=datetime(2026, 12, 24, 10, tzinfo=capture.SEOUL_TZ))
    start.assert_not_called()
    now = datetime(2026, 12, 24, 23, tzinfo=capture.SEOUL_TZ)
    instance._start_stock_news_if_due(market, now=now)
    instance._start_stock_news_if_due(market, now=now)
    start.assert_called_once()
    assert start.call_args.args[0] == 'stock_news_capture'


def test_latest_scoped_run_does_not_replace_whole_session_evidence(monkeypatch):
    from contextlib import nullcontext

    db = Mock()
    monkeypatch.setattr(capture, 'session_scope', lambda **_: nullcontext(db))
    db.execute.return_value = [
        ('external_news_collect', 'blocked', 'auto_close_scheduler', {}),
        ('external_news_collect', 'completed', 'manual', {'symbols': ['005930']}),
        ('market_risk_filter', 'completed', 'auto_eod_followup_resume', {'symbols': ['005930']}),
    ]
    state = capture._stage_state(DAY)
    assert state.get('external_news_collect') != 'completed'
    assert state['market_risk_filter'] == 'completed'
    for status in ('running', 'completed'):
        db.execute.return_value = [
            ('external_news_collect', status, 'auto_close_scheduler', {}),
            ('external_news_collect', 'blocked', 'auto_close_scheduler', {}),
        ]
        assert capture._stage_state(DAY)['external_news_collect'] == status
    db.scalars.return_value = [
        {'result_summary': {'summary': {'collected_symbol_count': 1}}},
        {'result_summary': {'eligible_symbols': ['000001', '000002']}},
    ]
    assert capture._previous_targets(DAY) == ['000001', '000002']


def test_persist_failure_does_not_repeat_prior_symbols_or_retry_forever(tmp_path, monkeypatch):
    import pytest

    monkeypatch.setattr(capture, '_stage_state', lambda _: {})
    monkeypatch.setattr(capture, '_previous_targets', lambda _: ['000001', '000002'])
    calls = []

    async def broken(*, symbols, checkpoint, **_):
        for symbol in symbols:
            calls.append(symbol)
            checkpoint(symbol, observed=False)
            if symbol == '000002':
                raise RuntimeError('storage temporarily unavailable')
            checkpoint(symbol, observed=True)

    monkeypatch.setattr(capture, 'external_news_service', SimpleNamespace(
        provider_status=lambda: {'enabled': True}, collect_for_symbols=broken,
    ))
    for _ in range(3):
        with pytest.raises(RuntimeError, match='storage temporarily unavailable'):
            capture.capture_stock_news(DAY, directory=tmp_path)
    assert capture.capture_stock_news(DAY, directory=tmp_path)['status'] == 'exhausted'
    assert calls == ['000001', '000002', '000002', '000002']


def test_confirmed_candidates_get_new_retry_budget_but_keep_successes(tmp_path, monkeypatch):
    capture.write_checkpoint(tmp_path / f'{DAY}.json', {
        'date': DAY.isoformat(), 'scope': 'previous_candidates',
        'targets': ['000001', '000002'], 'observed': ['000001'],
        'attempts': {'000002': capture.MAX_ATTEMPTS}, 'circuit_failures': capture.MAX_ATTEMPTS,
    })
    state = dict.fromkeys(capture.PREREQUISITES, 'completed')
    monkeypatch.setattr(capture, '_stage_state', lambda _: state)
    monkeypatch.setattr(capture, 'load_agent_feedback_eligible_symbols',
                        lambda **_: ['000001', '000002'])
    fetch = AsyncMock(return_value={'items': [{'symbol': '000002', 'status': 'ok'}]})
    monkeypatch.setattr(capture, 'external_news_service', SimpleNamespace(
        provider_status=lambda: {'enabled': True}, collect_for_symbols=fetch,
    ))
    assert capture.capture_stock_news(DAY, directory=tmp_path)['remaining'] == 0
    assert fetch.await_args.kwargs['symbols'] == ['000002']
    state.clear()
    previous = Mock()
    monkeypatch.setattr(capture, '_previous_targets', previous)
    capture.capture_stock_news(DAY, directory=tmp_path)
    previous.assert_not_called()
    fetch.assert_awaited_once()
