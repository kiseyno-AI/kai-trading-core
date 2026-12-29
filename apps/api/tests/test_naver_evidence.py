import json
from datetime import UTC, datetime, timedelta, timezone

import pytest
from sqlalchemy import insert, update

from app.analytics.naver_evidence import read_news, safe_news
from app.db import engine
from app.db_models import ExternalNewsItem, ExternalNewsItemSymbol, Symbol
from app.internal.exact_repair_manifest import canonical_json_sha256

CUTOFF = datetime(2026, 12, 29, 9, tzinfo=timezone(timedelta(hours=9)))
AT = CUTOFF - timedelta(hours=1)
EDGE = CUTOFF - timedelta(seconds=90)
CODE = '9999X0'
OTHER = '9999X1'


@pytest.fixture
def feed():
    with engine.connect() as db:
        def issuer(symbol, name):
            return db.scalar(insert(Symbol).values(
                symbol=symbol, name_ko=name, market='KOSPI', created_at=AT, updated_at=AT,
            ).returning(Symbol.id))

        main, other = issuer(CODE, '가나전자'), issuer(OTHER, '가나')

        def article(title='가나전자, 계약 공시', *, associated_at=AT, **changes):
            values = {'symbol_id': other, 'provider': 'naver_news_search', 'source': 'test', 'title': title,
                          'published_at': AT, 'collected_at': AT, 'created_at': AT, 'updated_at': AT}
            item = db.scalar(insert(ExternalNewsItem).values(
                {**values, **changes, 'url': 'https://example.org/' + title},
            ).returning(ExternalNewsItem.id))
            for symbol_id in (other, main):
                db.execute(insert(ExternalNewsItemSymbol).values(
                    symbol_id=symbol_id, external_news_item_id=item, associated_at=associated_at,
                ))

        yield db, article


def test_search_excerpt_requires_association_and_exact_issuer_in_title(feed):
    db, article = feed
    article('<b>가나전자</b>, &quot;해외 계약&quot;', description='&lt;b&gt;증가&lt;/b&gt;\nhttps://example.org/a')
    article('가나전자서비스, 공급', description='가나전자')
    article('대가나전자, 매출 증가')
    article('가나전자, 신규 계약', provider='other')
    result = read_news(db, {CODE, OTHER}, CUTOFF)
    assert set(result) == {CODE}
    row, = result[CODE]
    assert row == {
        'provider': 'naver_news_search', 'symbol': CODE, 'issuer': '가나전자',
        'title': '가나전자, "해외 계약"', 'description': '증가',
        'published_at': AT.astimezone(UTC).isoformat(),
        'available_at': (AT + timedelta(seconds=90)).astimezone(UTC).isoformat(),
        'evidence_id': row['evidence_id'],
    }
    assert safe_news(json.loads(json.dumps([row])), CODE, CUTOFF) == [row]
    assert read_news(db, {OTHER}, CUTOFF) == {}


@pytest.mark.parametrize('changes', [
    {'published_at': None}, {'published_at': CUTOFF - timedelta(days=3, seconds=1)},
    {'updated_at': AT - timedelta(seconds=5)},
    {'published_at': AT + timedelta(seconds=1)}, {'collected_at': EDGE}, {'updated_at': EDGE},
    {'created_at': EDGE}, {'associated_at': EDGE}, {'associated_at': CUTOFF + timedelta(days=1)},
])
def test_unknown_stale_inconsistent_and_late_source_times_are_excluded(feed, changes):
    db, article = feed
    article(**changes)
    assert read_news(db, {CODE}, CUTOFF) == {}


def test_newest_three_unique_stories_survive_syndication_and_symbol_revisions(feed):
    db, article = feed
    article('가나전자, 오래된 실적', published_at=AT - timedelta(days=1))
    article('가나전자, 수출 증가', published_at=AT - timedelta(minutes=25))
    excerpt = '계약 내용은 북미 판매량 증가에 따른 고객사 생산 설비 확장 및 부품 공급 관련 사항이다'
    article('가나전자, 신규 계약', published_at=AT - timedelta(minutes=15), description=excerpt)
    article('가나전자는 납품을 개시', published_at=AT - timedelta(minutes=10), description=excerpt)
    article('[속보] 가나전자, 매출 증가', published_at=AT - timedelta(minutes=5))
    article('가나전자 매출 증가', associated_at=EDGE - timedelta(seconds=1))
    rows = read_news(db, {CODE}, CUTOFF)[CODE]
    assert [r['title'] for r in rows] == ['가나전자 매출 증가', '가나전자는 납품을 개시', '가나전자, 수출 증가']
    assert datetime.fromisoformat(rows[0]['available_at']) == CUTOFF - timedelta(seconds=1)
    assert safe_news(rows * 2, CODE, CUTOFF) == rows
    db.execute(update(Symbol).where(Symbol.symbol == CODE).values(updated_at=EDGE))
    assert read_news(db, {CODE}, CUTOFF) == {}


def test_frozen_news_revalidates_even_with_recomputed_digest(feed):
    db, article = feed
    article('가나전자, ' + '신제품' * 150, description='수주' * 500)
    row, = read_news(db, {CODE}, CUTOFF)[CODE]
    assert len(row['title']) == 150 and len(row['description']) == 300
    assert safe_news([row], OTHER, CUTOFF) == []
    assert safe_news([row], CODE, AT + timedelta(seconds=90)) == []
    assert safe_news([row], CODE, CUTOFF.replace(tzinfo=None)) == []
    assert safe_news([row], CODE, CUTOFF + timedelta(days=3)) == []
    assert safe_news([dict(row, description='변조'), {}], CODE, CUTOFF) == []
    cases: list[dict] = [
        {'provider': 'different'}, {'title': '가나전자서비스, 계약'}, {'description': 'https://bad.test/path'},
        {'title': '<b>가나전자</b>, 매출'}, {'title': '가나전자, ' + '매출' * 100}, {'raw': 'secret'},
        {'published_at': 'unknown'}, {'available_at': AT.isoformat()}, {'description': ['뉴스']},
    ]
    for invalid in cases:
        changed = {**row, **invalid}
        del changed['evidence_id']
        changed['evidence_id'] = canonical_json_sha256(changed)
        assert safe_news([changed], CODE, CUTOFF) == []


def test_delayed_ingestion_retains_abbreviations_and_cleans_nested_markup_once(feed):
    db, article = feed
    created = AT + timedelta(seconds=2)
    article('가나전자, AI:매출 10.2% 증가', description='&amp;lt;b&amp;gt;수출&amp;lt;/b&amp;gt; https&amp;colon;//bad.test',
            published_at=CUTOFF - timedelta(days=3), created_at=created, updated_at=created)
    row, = read_news(db, {CODE}, CUTOFF)[CODE]
    assert row['description'] == '수출'
    assert row['title'] == '가나전자, AI:매출 10.2% 증가'
    assert datetime.fromisoformat(row['available_at']) == created + timedelta(seconds=90)
    assert safe_news([row], CODE, CUTOFF) == [row]


def test_reject_unbounded_batches(feed):
    db, article = feed
    article()
    assert read_news(db, {CODE} | {str(100000 + i) for i in range(30)}, CUTOFF) == {}


def test_title_cut_does_not_invent_attribution(feed):
    db, article = feed
    article('가' * 145 + ' 가나전자서비스 실적 발표')
    assert read_news(db, {CODE}, CUTOFF) == {}
