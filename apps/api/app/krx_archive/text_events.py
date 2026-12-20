"""Point-in-time Korean headline features for offline research only."""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from html import unescape


def available_at(
    published_at: datetime | None,
    collected_at: datetime | None,
    associated_at: datetime | None,
    classified_at: datetime | None,
) -> datetime | None:
    """Use an exclusive cutoff after every input was observed."""
    stamps = [stamp for stamp in (published_at, collected_at, associated_at, classified_at) if stamp is not None]
    if any(stamp.utcoffset() is None for stamp in stamps):
        raise ValueError('missing time zone')
    if len(stamps) != 4:
        return None
    return max(stamps, key=lambda stamp: stamp.astimezone(timezone.utc))


def normalize_title(title: str) -> str:
    """Group reprints while retaining revisions, decimal points and signed amounts."""
    text = unicodedata.normalize('NFKC', unescape(title)).casefold().replace('−', '-')
    text = re.sub(r'<[^<>]{1,120}>|\[(?:속보|단독|공시|특징주|종합\d*보?)\]', '', text)
    return ''.join(re.findall(r'[가-힣a-z0-9%?]+|[.+\-](?=\d)', text))


@dataclass(frozen=True, slots=True)
class Event:
    """Direction describes the event. Risk and confidence are ordinal research scores."""

    kind: str
    direction: int
    risk: float
    confidence: float


def _earnings(text: str) -> Event:
    better = bool(re.search(r'(?:영업이익|순이익).{0,18}(?:개선|증가|급증|성장)|흑자전환|적자축소', text))
    worse = bool(re.search(r'(?:영업이익|순이익).{0,18}(?:감소|급감|하락)|적자전환|적자확대', text))
    return Event('earnings', int(better) - int(worse), 0.4 if worse else 0.0, 0.7)


def classify_event(title: str) -> Event:
    """Classify only what can be supported by a single headline."""
    text = normalize_title(title)
    if re.search(r'사실무근|사실(?:이)?아니|부인(?:$|하|했)|근거없', text):
        return Event('denial', 0, 0.0, 0.8)
    if re.search(r'^정정|기재정정|첨부정정|정정(?:공시|신고|$)', text):
        return Event('correction', 0, 0.0, 0.8)
    if re.search(r'정지해제|거래재개|회생절차종결|위기(?:탈출|모면)|취하|철회|기각|리스크해소', text):
        return Event('unknown', 0, 0.0, 0.0)
    if '?' in text or re.search(
        r'가능성|미확정|예정|검토|관측|전망|기대|루머|추진|우려|여부심의|이의신청|위기|조회공시요구에대한답변'
        r'|(?:부도|파산|상장폐지|기한이익상실|회생신청|계약체결)설', text
    ):
        return Event('commentary', 0, 0.0, 0.4)
    if re.search(r'회생절차개시|기업회생신청|법정관리(?:신청|돌입)', text):
        return Event('rehabilitation', -1, 1.0, 0.95)
    if re.search(r'기한(?:의)?이익(?:의)?상실|채무불이행|원리금(?:미지급|연체)|부도발생|최종부도|파산신청', text):
        return Event('default', -1, 1.0, 0.95)
    if '상장폐지' in text or '거래정지' in text:
        # Warrants, mixed-symbol roundups and administrative pauses are distinct.
        if re.search(r'신주인수권|채권|공매도금지|투자경고|심의|거래정지예고', text):
            return Event('commentary', 0, 0.0, 0.4)
        if re.search(r'주식(?:병합|분할|교환)|액면(?:분할|병합)', text):
            return Event('suspension', 0, 0.5, 0.8)
        if '상장폐지' in text:
            return Event('delisting', -1, 1.0, 0.9)
        return Event('suspension', -1, 0.9, 0.9)
    # A pledge agreement can include both "contract" and "largest shareholder".
    if re.search(r'담보권(?:의)?실행|반대매매(?:로|발생|실행|당해)', text):
        return Event('collateral_execution', -1, 0.9, 0.9)
    if re.search(r'담보(?:제공)?(?:계약|대출)?.{0,5}(?:해소|취소|해제|해지)', text):
        return Event('collateral_release', 0, 0.0, 0.8)
    if re.search(r'주식담보|담보제공|담보권|담보대출|담보차입', text):
        return Event('collateral', 0, 0.4, 0.8)
    if re.search(r'(?:단일판매|공급계약|판매계약|납품계약|수주).{0,10}(?:취소|해지|파기|해제)', text):
        return Event('termination', -1, 0.6, 0.9)
    if '소송' in text:
        return Event('lawsuit', 0, 0.4, 0.8)
    if re.search(r'순매도|타법인주식|자회사지분|계열사주식', text):
        return Event('unknown', 0, 0.0, 0.0)
    if re.search(r'(?:지분|보유주식|주식|자사주).{0,12}(?:매각|매도|처분)|보유비율.{0,18}(?:감소|급감)', text):
        return Event('ownership_sale', -1, 0.4, 0.7)
    if re.search(r'전환사채|신주인수권부사채|교환사채|유상증자|차입금|회사채발행|cb발행', text):
        return Event('financing', 0, 0.4, 0.8)
    if re.search(r'영업이익|순이익|영업손실|잠정실적|실적발표|흑자전환|적자전환|매출액또는손익구조', text):
        return _earnings(text)
    if re.search(r'(?:자기주식|자사주).{0,10}(?:취득|매입)(?:신탁계약체결)?결정', text):
        return Event('buyback', 1, 0.0, 0.8)
    if re.search(r'(?:공급|판매|납품|수주)계약(?:을)?체결|수주(?:성공|확정)', text):
        return Event('contract', 1, 0.0, 0.9)
    if re.search(r'주가|상한가|하한가|신고가|급등|급락|원마감', text):
        return Event('commentary', 0, 0.0, 0.5)
    return Event('unknown', 0, 0.0, 0.0)
