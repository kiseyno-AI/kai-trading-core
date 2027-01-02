import unittest

from routing import classify, route


class RoutingTests(unittest.TestCase):
    def test_model_analysis_defaults_to_an_independent_risk_review(self):
        kind = classify("모델링이랑 알고리즘 분석")
        self.assertEqual(kind, "modeling")
        plan = route(kind, {"risk-manager", "quant-analyst", "python-pro"}, {})
        self.assertEqual(plan["primary"], "quant-analyst")
        self.assertEqual(plan["reviewer"], "risk-manager")
        self.assertTrue(plan["checks"])

    def test_algorithm_and_validation_requests_in_both_languages(self):
        for kind, request, reviewer in (
            ("algorithm", "랭킹 알고리즘 분석", "python-pro"),
            ("algorithm", "Analyze the ranking algorithm", "python-pro"),
            ("modeling", "Fit a prediction model", "risk-manager"),
            ("validation", "예측 모델의 백테스트 실행", "risk-manager"),
            ("validation", "Walk-forward validation for the scoring algorithm", "risk-manager"),
            ("validation", "시계열 데이터 누수 검사", "risk-manager"),
        ):
            with self.subTest(request=request):
                self.assertEqual(classify(request), kind)
                plan = route(kind, {"quant-analyst", "risk-manager", "python-pro"}, {})
                self.assertEqual((plan["primary"], plan["reviewer"]), ("quant-analyst", reviewer))
                self.assertNotIn(request, str(plan))

    def test_distinguishes_implementation_and_explicit_research_tasks(self):
        available = {
            "backend-developer",
            "python-pro",
            "trading_core_api_specialist",
            "risk-manager",
            "docs-researcher",
            "fintech-engineer",
            "quant-analyst",
        }
        for kind, request, lead in (
            ("docs", "FastAPI 공식 문서 확인", "docs-researcher"),
            ("api", "Add a FastAPI endpoint", "trading_core_api_specialist"),
            ("python", "pytest 타입 오류 수정", "python-pro"),
            ("risk", "Analyze drawdown risk", "risk-manager"),
            ("data", "데이터 파이프라인 결측치 확인", "backend-developer"),
            ("general", "어제 하던 거 계속해", "parent"),
            ("general", "Change Codex model settings", "parent"),
            ("general", "모델링과 API 개발 둘 다 진행", "parent"),
        ):
            with self.subTest(request=request):
                self.assertEqual(classify(request), kind)
                self.assertEqual(route(kind, available, {})["primary"], lead)

    def test_scores_require_enough_matching_work_and_a_material_advantage(self):
        available = {"backend-developer", "python-pro", "quant-analyst"}
        for incumbent, challenger, expected in (
            ((3, 5), (4, 5), "backend-developer"),
            ((3, 5), (15, 20), "python-pro"),
            ((4, 5), (4, 4), "python-pro"),
            ((1, 4), (5, 5), "python-pro"),
            ((2, 5), (9, 5), "python-pro"),
            ((5, 10), (7, 10), "backend-developer"),
        ):
            with self.subTest(incumbent=incumbent, challenger=challenger):
                scores = {
                    "python-pro": incumbent,
                    "backend-developer": challenger,
                    "quant-analyst": (99, 99),
                }
                self.assertEqual(route("python", available, scores)["primary"], expected)
        self.assertEqual(
            route("modeling", available, {"python-pro": (99, 99)})["primary"], "quant-analyst"
        )

    def test_missing_roles_are_never_dispatched(self):
        plan = route("validation", {"python-pro", "risk-manager"}, {"quant-analyst": (5, 5)})
        self.assertEqual(plan["primary"], "parent")
        self.assertIsNone(plan["reviewer"])
        self.assertEqual(route("api", {"backend-developer"}, {})["primary"], "backend-developer")
        self.assertIsNone(route("modeling", {"quant-analyst"}, {})["reviewer"])
        self.assertEqual(route("unknown", {"risk-manager"}, {})["primary"], "parent")

    def test_korean_particles_and_spaced_validation_terms(self):
        for request, expected in (
            ("FastAPI로 API를 추가해", "api"),
            ("Python으로 작성", "python"),
            ("스코어링 모델 검증", "validation"),
            ("예측 모델 백 테스트", "validation"),
            ("model validation", "validation"),
            ("back-test the ranking algorithm", "validation"),
        ):
            with self.subTest(request=request):
                self.assertEqual(classify(request), expected)

    def test_research_intent_in_short_follow_ups(self):
        for request, expected in (
            ("과적합이나 룩어헤드 편향이 있는지 확인해줘", "validation"),
            ("파이썬으로 모델을 검증해 줘", "validation"),
            ("리스크 모델을 검증해 줘", "validation"),
            ("알고리즘의 검증", "validation"),
            ("시계열 홀드아웃 성능 평가", "validation"),
            ("리스크 한도 분석해 줘", "risk"),
            ("pytest로 단위 테스트를 만들어 줘", "python"),
            ("기존 대비 예측 모델의 성능을 표본 외 구간에서 비교해", "validation"),
            ("데이터 누수 없는지 모델 성능 평가해줘", "validation"),
            ("신호 점수 산식 분석해줘", "algorithm"),
            ("가중치 최적화와 파라미터 튜닝", "modeling"),
            ("배치 실행 파라미터를 확인해", "general"),
            ("API 응답 점수 읽어줘", "api"),
            ("Check for overfitting on held-out dates", "validation"),
        ):
            with self.subTest(request=request):
                self.assertEqual(classify(request), expected)
