"""Point-in-time market and industry news observations for offline studies."""
from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping
from datetime import date, datetime, timedelta

from .text_events import normalize_title
from .times import source_time

# Exposure hypotheses for the local 15-ETF sector panel. No inferred holding weights.
_SECTOR_TERMS = {
    '091160': '반도체|hbm|d램|낸드',
    '091170': '은행',
    '091180': '자동차|완성차|전기차',
    '102960': '기계장비|산업기계|전력기기|변압기',
    '102970': '증권사|증권업',
    '117460': '석유화학|정유업|정유사|정제마진',
    '117680': '철강|철근|열연강판',
    '117700': '건설업|건설사|건설공사',
    '140700': '보험사|보험업|손해보험|생명보험',
    '140710': '항공사|항공업|해운|운송업|물류업',
    '244580': '바이오|신약',
    '266370': '디스플레이|oled|it기기',
    '266390': '백화점|면세점|의류',
    '266410': '식품|화장품|생활용품',
    '266420': '의료기기|제약',
}
SECTORS = tuple(_SECTOR_TERMS)
_SECTOR = re.compile('|'.join(f'(?P<s{code}>{terms})' for code, terms in _SECTOR_TERMS.items()))
_PRICE = re.compile(r'(급등|상승|폭등|강세|급락|하락|폭락|약세)')
_BUSINESS = re.compile(
    r'(?:수출|매출|영업이익|수요|공급계약|수주|판매량|판매액|출하량|정제마진).{0,10}?'
    r'(증가|개선|증대|급증|회복|성공|체결|감소|취소|해지|악화|부진|급감|위축)'
)
_MARKET = (
    'war_action', 'war_threat', 'ceasefire', 'tariff', 'tariff_relief',
    'oil_up', 'oil_down', 'fx_up', 'fx_down', 'semiconductor',
    'market_risk', 'market_relief', 'correction',
)


def _move(text: str, subject: str, prefix: str, *, invert: bool = False) -> str | None:
    match = re.search(subject, text)
    if match:
        move = _PRICE.search(text[match.end():match.end() + 12])
        if move:
            up = move[0] in {'급등', '상승', '폭등', '강세'}
            return prefix + ('_up' if up != invert else '_down')
    return None


def classify_headline(title: str, topic_key: str = '') -> frozenset[str]:
    """Ignore the search key so the same headline has one label set across topics."""
    return _labels(normalize_title(title))


def _labels(text: str) -> frozenset[str]:
    if text.startswith(('정정', '기사정정', '바로잡습니다', '오보')):
        return frozenset({'correction'})
    if re.search(r'부인|사실무근|가능성시사|검토|추진|기대|전망|예상|감소폭|증가폭|희박', text):
        return frozenset()
    labels: set[str] = set()
    if re.search(r'휴전|정전협정|종전합의', text) and not re.search(r'무역|관세|통상', text):
        if re.search(r'불발|결렬|파기|붕괴|위반', text):
            labels.add('war_threat')
        elif re.search(r'합의|발효|체결|성립|시행', text) and not re.search(r'가능성|협의|논의|조건', text):
            labels.add('ceasefire')
    # "Air raid" is also a common business metaphor for cheap imports.
    elif re.search(r'미사일|침공|무력충돌|무력공격|전쟁발발|확전|군사공격|폭격|포격', text) or (
        '공습' in text and re.search(r'사상|사망|공군|전투기|군사|방공|군기지|공습경보|드론|수도에', text)
    ):
        if re.search(r'위협|가능성|경고|우려|긴장|예고|위기|경보', text):
            labels.add('war_threat')
        elif re.search(r'공습|발사(?!대|체)|침공|무력충돌|전쟁발발|확전|군사공격|폭격|포격', text):
            labels.add('war_action')
    if '관세' in text and not re.search(r'관세청|관세사|무산|논의|불발|가능성|설문|으름장', text):
        if re.search(r'관세.{0,8}(철회|면제|유예|완화|폐지|인하)', text):
            labels.add('tariff_relief')
        elif re.search(r'관세.{0,8}(부과|발효|인상|강화|폭탄)', text):
            labels.add('tariff')
    oil = _move(text, r'국제유가|원유가격|원유가|브렌트유|wti|^유가(?!증권)', 'oil')
    fx = _move(text, r'원달러|달러원', 'fx') or _move(text, r'원화', 'fx', invert=True)
    for move in (oil, fx):
        if move:
            labels.add(move)
            labels.add(('pressure_' if move.endswith('_up') else 'opportunity_') + '140710')

    if labels & {'war_threat', 'war_action', 'tariff', 'fx_up', 'oil_up'}:
        labels.add('market_risk')
    if labels & {'ceasefire', 'tariff_relief', 'fx_down', 'oil_down'}:
        labels.add('market_relief')
    for match in _SECTOR.finditer(text):
        assert match.lastgroup
        code = match.lastgroup[1:]
        if code == '091160':
            labels.add('semiconductor')
        if code in {'091180', '117680'}:
            if 'tariff' in labels:
                labels.add('pressure_' + code)
            if 'tariff_relief' in labels:
                labels.add('opportunity_' + code)
        activity = _BUSINESS.search(text[match.start():match.end() + 18])
        if activity:
            improved = activity[1] in {'증가', '개선', '증대', '급증', '회복', '성공', '체결'}
            labels.add(('opportunity_' if improved else 'pressure_') + code)
    return frozenset(labels)


_FEATURES = _MARKET + tuple(p + code for p in ('pressure_', 'opportunity_') for code in SECTORS)
_WINDOW_ROLLOVER = timedelta(hours=16)  # 08:00 KST begins the next reporting day.
_MAX_LAG = timedelta(days=1)


def _stamp(value: object) -> datetime:
    if isinstance(value, datetime):
        value = value.isoformat()
    if not isinstance(value, str):
        raise TypeError('timestamp required')
    return source_time(value)


def _observations(
    rows: Iterable[Mapping[str, object]], start: date, end: date,
) -> Iterator[tuple[date, datetime, str, str]]:
    for row in rows:
        key, title = row.get('url_hash'), row.get('title')
        if not isinstance(key, str) or not key.strip() or not isinstance(title, str):
            continue
        try:
            published = _stamp(row.get('published_at'))
            stamp = max(published, _stamp(row.get('first_seen_at')))
            for column in ('observed_at', 'source_available_at', 'available_at'):
                if column in row:
                    stamp = max(stamp, _stamp(row[column]))
            day = (stamp + _WINDOW_ROLLOVER).date()
        except (TypeError, ValueError, OverflowError):
            continue
        if start <= day <= end and stamp - published <= _MAX_LAG:
            text = normalize_title(title)
            if text:
                yield day, stamp, key, text


def _daily_counts(
    rows: Iterable[Mapping[str, object]], start: date, end: date,
) -> dict[date, Counter[str]]:
    # A same-day correction supersedes the version available earlier that morning.
    latest: dict[date, dict[str, tuple[datetime, str]]] = defaultdict(dict)
    for day, stamp, key, text in _observations(rows, start, end):
        old = latest[day].get(key)
        if not old or stamp > old[0]:
            latest[day][key] = stamp, text
        elif stamp == old[0] and text != old[1]:
            latest[day][key] = stamp, '정정'

    counts: dict[date, Counter[str]] = defaultdict(Counter)
    for day in sorted(latest):
        yesterday = latest.get(day - timedelta(days=1), {})
        seen = {text for _, text in yesterday.values()}
        # A revision and its reprints share a label, regardless of ingestion order.
        revised = {text for key, (_, text) in latest[day].items() if key in yesterday}
        for text in {title for _, title in latest[day].values()} - seen:
            counts[day]['count'] += 1
            counts[day].update({'correction'} if text in revised else _labels(text))
    return counts


def industry_features(
    rows: Iterable[Mapping[str, object]], days: Iterable[date],
) -> dict[date, dict[str, float | None]]:
    """Return visibility shares in [d-1 08:00, d 08:00) KST and lagged deviations.

    Supply market + line rows including 31 prior calendar days. The 7d and 30d
    values are today's share minus pooled share over the previous N days. A
    missing day invalidates that basis. Counts measure observed articles only.
    """
    dates = sorted(set(days))
    if not dates:
        return {}
    counts = _daily_counts(rows, dates[0] - timedelta(days=31), dates[-1])
    results = {}
    for day in dates:
        current = counts[day]
        total = current['count']
        features: dict[str, float | None] = {'count': total}
        for name in _FEATURES:
            features[name] = current[name] / total if total else None
        for n in (7, 30):
            history = [counts[day - timedelta(days=i)] for i in range(1, n + 1)]
            baseline = sum(history, Counter()) if total and all(history) else Counter()
            for name in _FEATURES:
                features[f'{name}_{n}d'] = (
                    current[name] / total - baseline[name] / baseline['count'] if baseline else None
                )
        results[day] = features
    return results
