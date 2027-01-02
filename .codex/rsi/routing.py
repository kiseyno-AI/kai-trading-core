"""Local role selection for Core development. Only predefined, sanitized hints leave this module."""

import re
from fractions import Fraction

_PROFILES: dict[str, tuple[tuple[str, ...], str | None, tuple[str, ...]]] = {
    "modeling": (
        ("quant-analyst",),
        "risk-manager",
        ("Check feature timestamps for leakage.", "Compare to a baseline on held-out dates."),
    ),
    "algorithm": (
        ("quant-analyst",),
        "python-pro",
        (
            "Verify the rule on a hand-calculated example.",
            "Check edge cases and runtime on fixed inputs.",
        ),
    ),
    "validation": (
        ("quant-analyst",),
        "risk-manager",
        (
            "Replay a chronological holdout. Perturb future data and check earlier predictions stay fixed.",
            "Check costs and regime sensitivity.",
        ),
    ),
    "risk": (
        ("risk-manager",),
        "quant-analyst",
        ("Check downside under stress and state the assumptions.",),
    ),
    "docs": (("docs-researcher",), None, ("Verify claims against the relevant official version.",)),
    "data": (
        ("backend-developer", "python-pro"),
        "quant-analyst",
        ("Check missing rows, duplicates and point-in-time availability.",),
    ),
    "api": (
        ("trading_core_api_specialist", "backend-developer"),
        "docs-researcher",
        ("Check the API contract and error paths.",),
    ),
    "python": (
        ("python-pro", "backend-developer"),
        None,
        ("Reproduce with an isolated test and check the unaffected path.",),
    ),
    "general": ((), None, ()),
}
KINDS = tuple(_PROFILES)


# A requested backtest is a validation task even when it names the model being tested.
_PATTERNS = {
    "docs": r"공식\s*문서|문서\s*(?:확인|조사)|\b(?:documentation|docs|release notes)\b",
    "api": r"엔드포인트|미들웨어|\b(?:fastapi|apis?|endpoints?|middleware)\b",
    "validation": (
        r"백\s*테스(?:트|팅)|워크\s*포워드|데이터\s*누수|미래\s*(?:정보|데이터)|"
        r"(?:교차|알고리즘|모델|모형|전략)[을를의]?\s*(?:검증|성능\s*평가)|"
        r"홀드\s*아웃|표본\s*외|과적합|룩\s*어헤드|"
        r"\b(?:back[ -]?test(?:s|ing)?|walk[ -]forward|out[ -]of[ -]sample|held[ -]out|hold[ -]?out|"
        r"overfitting|(?:cross|model|algorithm|strategy)[ -]validation|leakage|look[ -]?ahead)\b"
    ),
    "risk": r"리스크|위험\s*(?:도|분석)|낙폭|\b(?:risk|drawdowns?|stress test)\b",
    "modeling": (
        r"모델링|모형|(?:예측|분류|회귀)\s*모델|모델[을의]?\s*(?:학습|훈련|분석|적합)|피처|특성\s*선택|"
        r"가중치\s*최적화|파라미터\s*튜닝|"
        r"\b(?:modell?ing|(?:prediction|predictive|regression|forecasting) models?|feature engineering|model training)\b"
    ),
    "algorithm": r"알고리즘|랭킹|스코어링|점수\s*산식|매매\s*전략|\b(?:algorithms?|algorithmic|ranking|scoring|trading strateg(?:y|ies))\b",
    "data": r"결측|데이터\s*(?:품질|파이프라인|정합성|수집)|\b(?:etl|data (?:quality|pipeline|ingestion)|missing values)\b",
    "python": r"파이썬|타입\s*오류|단위\s*테스트|\b(?:python|pytest|mypy|ruff|unittest)\b",
}


def classify(text: str) -> str:
    text = text.casefold()
    # ASCII boundaries also match English labels followed by Korean particles (e.g. API를).
    matches = [kind for kind, pattern in _PATTERNS.items() if re.search(pattern, text, re.ASCII)]
    if "api" in matches and {"modeling", "algorithm", "validation"} & set(matches):
        return "general"
    return matches[0] if matches else "general"


def route(kind: str, available: set[str], scores: dict[str, tuple[int, int]]) -> dict:
    """Switch interchangeable leads only at >=5 outcomes each and >=20 percentage points gain."""
    candidates, reviewer, checks = _PROFILES.get(kind, _PROFILES["general"])
    eligible = [role for role in candidates if role in available]
    primary = "parent"
    reason = "unavailable" if candidates else "general"
    if eligible:
        primary = eligible[0]
        reason = "specialty" if primary == candidates[0] else "fallback"
    if len(eligible) == 2:
        alternate = eligible[1]
        wins, total = scores.get(primary, (0, 0))
        other_wins, other_total = scores.get(alternate, (0, 0))
        if (
            min(total, other_total) >= 5
            and 0 <= wins <= total
            and 0 <= other_wins <= other_total
            and Fraction(other_wins, other_total) - Fraction(wins, total) >= Fraction(1, 5)
        ):
            primary, reason = alternate, "verified"
    return {
        "primary": primary,
        "reviewer": reviewer if primary != "parent" and reviewer in available else None,
        "reason": reason,
        "checks": list(checks),
    }
