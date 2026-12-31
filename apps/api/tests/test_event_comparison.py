import json
from datetime import date, datetime

import pytest

from app.analytics import short_events as job
from app.analytics.short_thesis import evaluate
from app.internal.exact_repair_manifest import canonical_json_sha256
from app.krx_archive.access import KST
from tests.test_short_thesis import EVENT, REACTION, packet, responses

DAY = date(2026, 12, 28)
CODE = '005930'


def news():
    item = {
        'provider': 'naver_news_search',
        'symbol': CODE,
        'issuer': '삼성전자',
        'title': '삼성전자, 신규 계약',
        'description': '조건 일부 미공개',
        'published_at': '2026-12-27T22:00:00+00:00',
        'available_at': '2026-12-27T22:20:00+00:00',
    }
    return {**item, 'evidence_id': canonical_json_sha256(item)}


def test_news_decider_cites_a_matching_item_without_leaking_into_summary():
    prompts: list = []
    extra = {'news_id': news()['evidence_id'], 'news_quote': '조건 일부 미공개', 'news_use': 'repeat'}
    result = evaluate(packet(news=[news()]), responses(prompts, second=extra), with_news=True)
    assert 'news' not in prompts[0][1]
    assert prompts[1][1]['news'] == [news()]
    assert result['decision']['news_use'] == 'repeat'
    with pytest.raises(ValueError):
        evaluate(packet(news=[news()]), responses([], second=dict(extra, news_quote='없는 문장')), with_news=True)
    with pytest.raises(ValueError):
        evaluate(packet(news=[news()]), responses([], second=dict(extra, news_id='b' * 64)), with_news=True)


def test_missing_news_is_not_a_silent_control_or_a_reason_to_spend_tokens():
    item = {**news(), 'description': 'changed'}
    calls: list = []
    result = evaluate(packet(news=[item]), responses(calls), with_news=True)
    assert result['reason'] == 'no_verified_news' and not calls
    evaluate(packet(news=[news()]), responses(calls))
    assert all('news' not in row for _, row in calls)


def test_signal_uses_its_own_horizon_and_cash_evidence_even_for_a_flat_open(tmp_path):
    from app.analytics.signal_fundamentals import read_fundamentals
    from tests.test_signal_fundamentals import _filings

    _filings(tmp_path, {'code': '11014', 'month': '09', 'ytd': '50', 'prior_ytd': '40'})
    cutoff = datetime.fromisoformat('2026-03-02T08:55:00+09:00')
    record = read_fundamentals(tmp_path, {CODE: '00126380'}, cutoff)[CODE]
    prompts: list = []
    evt = {**EVENT, 'corp_code': '00126380', 'receipt_no': '20260227000001'}
    sample = packet(
        events=[evt],
        cutoff=cutoff.isoformat(),
        session='2026-03-02',
        fundamentals=record,
        reaction={**REACTION, 'return_bps': 0},
    )

    def reply(role, prompt, schema):
        prompts.append((role, json.loads(prompt.split('INPUT_JSON\n')[1])))
        result = {k: v['enum'][0] for k, v in schema['properties'].items() if 'enum' in v}
        if role == 'fundamental-event-summarizer':
            return dict(result, quote='계약금액은 최근 매출액의 일부입니다.', qualification='마진 미공개')
        return dict(result, thesis='현금 유입과 수주 잔고 확대 가능', countercase='단가 하락 가능')

    result = evaluate(sample, reply, strategy='signal')
    assert result['status'] == 'hypothesis' and result['horizon_sessions'] == 20
    assert [role for role, _ in prompts] == ['fundamental-event-summarizer', 'signal-value-decider']
    assert 'reaction' not in prompts[0][1] and 'reaction' in prompts[1][1]
    assert prompts[0][1]['fundamentals']['filing']['cash_to_operating_income'] == 1.2
    assert 'estimate_revision' in prompts[1][1]['fundamentals']['missing']
    assert 'invalidate_at_bps' not in result

    def reply_news(role, prompt, schema):
        result = reply(role, prompt, schema)
        if role == 'signal-value-decider':
            result.update(news_quote='조건 일부 미공개', news_use='repeat')
        return result

    article = news()
    article.update(published_at='2026-03-01T21:00:00+00:00', available_at='2026-03-01T21:10:00+00:00')
    del article['evidence_id']
    article['evidence_id'] = canonical_json_sha256(article)
    paired = evaluate(dict(sample, news=[article]), reply_news, strategy='signal', with_news=True)
    assert paired['summary'] == result['summary']
    assert paired['decision']['news_id'] == article['evidence_id']
    assert paired['benchmark'] == '069500' and 'direction' not in paired
    assert prompts[2][1] == prompts[0][1] and prompts[3][1]['news'] == [article]
    for invalid in (None, {**record, 'filing': {**record['filing'], 'corp_code': '99999999'}}):
        assert evaluate({**sample, 'fundamentals': invalid}, reply, strategy='signal')['status'] == 'abstain'
    assert len(prompts) == 4


def _short_responder(prompts):
    def reply(prompt, *, schema, expected_model, **kwargs):
        extra = {'news_use': 'repeat', 'news_quote': '조건 일부 미공개', 'news_id': news()['evidence_id']}
        first = 'quote' in schema['properties']
        role = 'event-summarizer' if first else 'short-event-decider'
        choices = extra if 'news_id' in schema['properties'] else {}
        proof = {'provider': 'openai', 'model': expected_model.removeprefix('openai/'),
                 'fingerprint': {'rollout_size': 4096, 'rollout_mtime_ns': 123456789}}
        return responses(prompts, second=choices)(role, prompt, schema), {}, proof

    return reply


def test_frozen_news_reuses_exact_control_inputs_and_runs_only_one_more_decider(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    now = [datetime(2026, 12, 28, 8, 40, tzinfo=KST)]
    monkeypatch.setattr(job.access, 'now', lambda: now[0])
    monkeypatch.setattr(
        job,
        'read_disclosures',
        lambda *a: {
            'session': str(DAY),
            'cutoff': now[0].isoformat(),
            'status': 'available',
            'skipped': {},
            'symbols': {CODE: [EVENT]},
        },
    )
    monkeypatch.setattr(job, '_stored_news', lambda *a: {CODE: [news()]})
    monkeypatch.setattr(job, '_reactions', lambda *a: {CODE: REACTION})
    prompts: list = []

    monkeypatch.setattr(job, 'execute_observed', _short_responder(prompts))
    args = (tmp_path, tmp_path, DAY)
    assert job.run('freeze', *args, context=True)['coverage']['news_symbols'] == 1
    monkeypatch.setattr(job, '_stored_news', lambda *a: pytest.fail('reloaded news'))
    now[0] = now[0].replace(hour=9, minute=7)
    assert job.run('review', *args, CODE, with_news=True)['status'] == 'no_control'
    assert job.run('review', *args, CODE, strategy='signal')['calls'] == 0
    assert job.run('review', *args, CODE)['calls'] == 2
    path = tmp_path / f'{DAY}-{CODE}-review.json'
    saved = path.read_bytes()
    damaged = json.loads(saved)
    damaged['result']['summary']['qualification'] = '변조'
    for bad in (json.dumps(damaged).encode(), b'{}', b'{'):
        path.write_bytes(bad)
        assert job.run('review', *args, CODE, with_news=True)['status'] == 'unverified_control'
        assert len(prompts) == 2
    path.write_bytes(saved)
    monkeypatch.setattr(job, '_reactions', lambda *a: pytest.fail('reloaded market data'))
    assert job.run('review', *args, CODE, with_news=True) == {'status': 'hypothesis', 'calls': 1}
    assert job.run('review', *args, CODE, with_news=True)['status'] == 'already_attempted'
    assert len(prompts) == 3 and saved == path.read_bytes()
    assert prompts[2][1].pop('news') == [news()] and prompts[1][1] == prompts[2][1]
    paired = json.loads((tmp_path / f'{DAY}-{CODE}-news-review.json').read_bytes())
    assert paired['control_digest'] == job.digest(json.loads(saved))
    assert paired['result']['decision']['news_use'] == 'repeat'


def test_verify_completed_pair_rechecks_each_claim_and_prompt_without_rerunning_agents(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    at = datetime(2026, 12, 28, 9, 7, tzinfo=KST)
    monkeypatch.setattr(job.access, 'now', lambda: at)
    panel = {'session': str(DAY), 'cutoff': packet()['cutoff'], 'frozen_at': packet()['cutoff'],
             'symbols': {CODE: [EVENT]}, 'sample': [CODE], 'news': {CODE: [news()]}, 'coverage': {}}
    job.publish(tmp_path / f'{DAY}-panel.json', {'panel': panel, 'digest': job.digest(panel)})
    monkeypatch.setattr(job, '_reactions', lambda *a: {CODE: REACTION})

    monkeypatch.setattr(job, 'execute_observed', _short_responder([]))
    for paired in (False, True):
        assert job.run('review', tmp_path, tmp_path, DAY, CODE, with_news=paired)['status'] == 'hypothesis'
    monkeypatch.setattr(job, 'execute_observed', lambda *a, **kw: pytest.fail('reran agent'))
    args = (tmp_path, panel, CODE, 'short')
    after = at.replace(hour=12)
    with pytest.raises(ValueError):
        job.verified_review(*args, at.replace(minute=6))
    for suffix in ('review.json', 'news-review.json', 'summary.json', 'review.reserved', 'news-review.reserved'):
        path = tmp_path / f'{DAY}-{CODE}-{suffix}'
        saved = json.loads(path.read_bytes())
        paired = suffix.startswith('news')
        if 'calls' in saved:
            assert job.verified_review(*args, after, with_news=paired) == saved
        changes = [(saved, 'input_digest')]
        if 'calls' in saved:
            call = saved['calls'][-1]
            changes.extend([(call['proof'], 'model'), (call['proof'], 'provider'), (call['proof'], 'fingerprint'),
                            (call, 'role'), (call, 'prompt_digest'), (saved['result'], 'direction'),
                            (saved, 'cutoff'), (saved, 'completed_at')])
        if paired:
            changes.append((saved, 'control_digest'))
        for obj, key in changes:
            original = obj[key]
            obj[key] = at.replace(minute=15).isoformat() if key == 'completed_at' else None
            path.write_text(json.dumps(saved))
            with pytest.raises(ValueError):
                job.verified_review(*args, after, with_news=paired)
            obj[key] = original
        path.write_text(json.dumps(saved))


@pytest.mark.parametrize('elapsed,expected', [(1, False), (3, True)])
def test_prepare_requests_only_missing_originals_once_and_never_backdates(
    tmp_path, monkeypatch, elapsed, expected
):
    from app.core.settings import settings
    from app.external_news.provider import ExternalNewsItem, NaverNewsSearchProvider

    tmp_path.chmod(0o700)
    now = [datetime(2026, 12, 28, 8, 10, tzinfo=KST)]
    queried = []
    monkeypatch.setattr(job.access, 'now', lambda: now[0])
    event = {**EVENT, 'issuer': '삼성전자'}
    events = {
        CODE: [event],
        '000660': [dict(event, issuer='SK하이닉스')],
        '000001': [dict(event, basis='title')],
        '000002': [dict(event, correction=True)],
        '000003': [event, event],
    }
    monkeypatch.setattr(
        job,
        'read_disclosures',
        lambda *a: {
            'session': str(DAY),
            'cutoff': now[0].isoformat(),
            'status': 'available',
            'skipped': {},
            'symbols': events,
        },
    )
    monkeypatch.setattr(job, '_stored_news', lambda *a: {'000660': [news()]})
    monkeypatch.setattr(settings, 'naver_search_client_id', 'dummy')
    monkeypatch.setattr(settings, 'naver_search_client_secret', 'dummy')

    async def search(self, *, query, **kwargs):
        queried.append(query)
        return [
            ExternalNewsItem(
                'naver_news_search',
                None,
                news()['title'],
                '공시 기사',
                'https://not.stored',
                None,
                datetime.fromisoformat(news()['published_at']),
                {},
            )
        ]

    monkeypatch.setattr(NaverNewsSearchProvider, 'search_news', search)
    args = (tmp_path, tmp_path, DAY)
    assert job.run('prepare-news', *args)['status'] == 'outside_slot'
    now[0] = now[0].replace(minute=30)
    assert job.run('prepare-news', *args)['captured'] == 1
    assert job.run('prepare-news', *args)['status'] == 'already_attempted'
    assert queried == ['삼성전자']
    now[0] = now[0].replace(minute=30 + elapsed)
    assert job.run('freeze', *args, context=True)['coverage']['news_symbols'] == 1 + expected
    assert (CODE in json.loads((tmp_path / f'{DAY}-panel.json').read_bytes())['panel']['news']) is expected
    assert all(b'not.stored' not in p.read_bytes() for p in tmp_path.iterdir())
    assert job.run('prepare-news', *args)['status'] == 'already_frozen'


@pytest.mark.parametrize('fail,expected', [(False, 10), (True, 1)])
def test_search_cost_and_failure_isolation(tmp_path, monkeypatch, fail, expected):
    from app.analytics import preopen_news
    from app.core.settings import settings
    from app.external_news.provider import NaverNewsSearchProvider

    tmp_path.chmod(0o700)
    opening = datetime(2026, 12, 28, 9, 0, tzinfo=KST)
    start = opening.replace(hour=8, minute=25)
    monkeypatch.setattr(job.access, 'now', lambda: start)
    monkeypatch.setattr(settings, 'naver_search_client_id', 'dummy')
    monkeypatch.setattr(settings, 'naver_search_client_secret', 'dummy')
    calls = []
    delays = []

    async def search(self, *, query, display):
        calls.append(query)
        assert display == 10
        if fail:
            raise RuntimeError('untrusted upstream error')
        return []

    async def sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(NaverNewsSearchProvider, 'search_news', search)
    monkeypatch.setattr(preopen_news.asyncio, 'sleep', sleep)
    events = {str(100000 + i): [dict(EVENT, issuer=f'회사{i}')] for i in range(30)}
    monkeypatch.setattr(job, 'read_disclosures', lambda *a: {
        'session': str(DAY), 'cutoff': start.isoformat(), 'symbols': events,
    })
    monkeypatch.setattr(job, '_stored_news', lambda *a: {})
    result = job.run('prepare-news', tmp_path, tmp_path, DAY)
    assert result['status'] == ('provider_error' if fail else 'completed')
    assert result['queries'] == len(calls) == expected
    assert delays == [1] * (expected - 1)
    assert all(b'untrusted upstream' not in f.read_bytes() for f in tmp_path.iterdir())


def test_missing_issuer_excludes_only_that_event_before_calls(tmp_path, monkeypatch):
    event = EVENT.copy()
    del event['corp_code']
    panel = {
        'symbols': {CODE: [event], '000660': [EVENT]},
        'sample': [CODE, '000660'],
        'session': str(DAY),
        'cutoff': packet()['cutoff'],
    }

    def checked(symbols, cutoff):
        assert symbols == {'000660'}
        return {}

    monkeypatch.setattr(job, '_stored_news', checked)
    job._add_context(panel, tmp_path, tmp_path)
    assert panel['coverage']['sample_size'] == 2
    assert panel['coverage']['original_documents'] == 1
    assert panel['coverage']['errors'] == ['missing_issuer']
    for strategy in ('short', 'signal'):
        result = evaluate(packet(events=[event]), lambda *_: pytest.fail('model called'), strategy=strategy)
        assert result['reason'] == 'missing_issuer'
