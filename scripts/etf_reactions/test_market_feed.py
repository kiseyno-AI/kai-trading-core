import io
import os
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from zipfile import ZipFile

import market_feed as f

NOW = datetime.fromisoformat("2027-01-04T10:12:08+09:00")
FRONT = {"code": "A01703", "month": "202703", "expiry": "2027-03-11"}
F = "kospi200_future"
X = "usdkrw"


def quote(name, now):
    prior = now - timedelta(minutes=1)
    prefix = "futs_" if name == F else "optn_"
    head = (
        {"futs_shrn_iscd": "A01703", "hts_kor_isnm": "F 202703"}
        if name == F
        else {"stck_shrn_iscd": "FX@KRW", "hts_kor_isnm": "원/달러(KMB)"}
    )
    row = {
        "stck_bsop_date": prior.strftime("%Y%m%d"),
        "stck_cntg_hour": prior.strftime("%H%M00"),
    }
    row.update(
        {
            prefix + k: str(v)
            for k, v in {"oprc": 100, "hgpr": 102, "lwpr": 99, "prpr": 101}.items()
        }
    )
    return {"rt_cd": "0", "output1": head, "output2": [row]}


class Feed(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.p = Path(d.name)

    def test_no_side_effects_when_not_enabled_or_stale(self):
        with (
            patch.dict(os.environ, {"KAI_KIS_MARKET_FEED": "0"}),
            patch.object(f, "_reader") as reader,
        ):
            self.assertEqual(f.collect_quotes(NOW, True, self.p), {})
            os.environ["KAI_KIS_MARKET_FEED"] = "1"
            self.assertEqual(f.collect_quotes(NOW, False, self.p), {})
            reader.assert_not_called()
            self.assertFalse(list(self.p.iterdir()))

    def test_expiry_needs_confirmed_calendar_and_single_master(self):
        lines = ["1|A01703|KR4A01730006|F 202703|0|0|1|2001|KOSPI200"]
        buf = io.BytesIO()
        with ZipFile(buf, "w") as z:
            z.writestr(f.MEMBER, "\n".join(lines).encode())
        self.assertEqual(f._parse(buf.getvalue(), NOW.date(), lambda d: True), FRONT)
        with self.assertRaises(ValueError):
            f._parse(buf.getvalue(), NOW.date(), lambda d: False)
        with self.assertRaises(ValueError):
            f._parse(
                buf.getvalue(),
                datetime.fromisoformat("2027-03-12").date(),
                lambda d: True,
            )
        buf = io.BytesIO()
        with ZipFile(buf, "w") as z:
            z.writestr(f.MEMBER, "\n".join(lines * 2).encode())
        with self.assertRaises(ValueError):
            f._parse(buf.getvalue(), NOW.date(), lambda d: True)

    def test_single_header_list_is_unambiguous(self):
        for name in (X, F):
            sample = quote(name, NOW)
            header = sample["output1"]
            sample["output1"] = [header]
            self.assertEqual(f._decode(sample, name, FRONT, NOW, NOW)["value"], 101)
            for invalid in ([], [header, header], [None], None):
                sample["output1"] = invalid
                with self.assertRaises(TypeError):
                    f._decode(sample, name, FRONT, NOW, NOW)

    def test_ignore_unclosed_and_bad_bars(self):
        for name in (F, X):
            sample = quote(name, NOW)
            item = f._decode(sample, name, FRONT, NOW, NOW)
            self.assertEqual(item["value"], 101)
            self.assertEqual(
                datetime.fromisoformat(item["source_time"]), NOW.replace(second=0)
            )
            for change in (
                {"stck_cntg_hour": "101200"},
                {"stck_cntg_hour": "101000"},
                {"stck_bsop_date": "20261230"},
                {"futs_hgpr": "10", "optn_hgpr": "10"},
                {"futs_prpr": "NaN", "optn_prpr": "NaN"},
            ):
                bad = quote(name, NOW)
                bad["output2"][0].update(change)
                with self.assertRaises(ValueError):
                    f._decode(bad, name, FRONT, NOW, NOW)
            sample["output1"]["hts_kor_isnm"] = "other"
            with self.assertRaises(ValueError):
                f._decode(sample, name, FRONT, NOW, NOW)

    def test_repeated_calls_and_15min_per_instrument_circuit_breaker(self):
        def get(name, front, now):
            if name == X:
                return {"rt_cd": "0", "output1": {}, "output2": []}, now
            return quote(name, now), now

        reader = Mock(side_effect=get)
        with (
            patch.dict(os.environ, {"KAI_KIS_MARKET_FEED": "1"}),
            patch.object(f, "_reader", return_value=reader),
            patch.object(f, "_master", return_value=FRONT) as master,
        ):
            for delay, n in [(0, 2), (10, 2), (61, 3), (899, 4), (962, 6)]:
                data = f.collect_quotes(NOW + timedelta(seconds=delay), True, self.p)
                self.assertNotIn(X, data)
                self.assertEqual(reader.call_count, n)
                if delay != 10:
                    self.assertIn(F, data)
            self.assertEqual(master.call_count, 1)

    def test_token_failure_and_expiry_never_hit_the_broker(self):
        cache = Mock()
        cache.load_failure.return_value = None
        cache.load_token.return_value = SimpleNamespace(
            expires_at=NOW + timedelta(minutes=3), access_token="test"
        )
        with self.assertRaises(ValueError):
            f._valid(cache, NOW)
        cache.load_failure.return_value = True
        cache.load_token.return_value = None
        with self.assertRaises(ValueError):
            f._valid(cache, NOW)

    def test_foreign_chart_is_x_and_get_only(self):
        path, tr, params = f._request_spec(X, FRONT, NOW)
        self.assertEqual(params["FID_COND_MRKT_DIV_CODE"], "X")
        self.assertEqual(params["FID_INPUT_ISCD"], "FX@KRW")
        self.assertIn("/quotations/", path)
        self.assertEqual(tr, "FHKST03030200")
        _, tr, params = f._request_spec(F, FRONT, NOW)
        self.assertEqual(params["FID_INPUT_HOUR_1"], "101100")
        self.assertEqual(tr, "FHKIF03020200")
        with self.assertRaises(ValueError):
            f._request_spec("order", FRONT, NOW)

    def test_authorization_failure_stops_both_and_failure_cannot_refresh(self):
        reader = Mock(side_effect=f.Suspend)
        with (
            patch.dict(os.environ, {"KAI_KIS_MARKET_FEED": "1"}),
            patch.object(f, "_reader", return_value=reader),
            patch.object(f, "_master", return_value=FRONT) as master,
        ):
            for delay in (0, 61, 899):
                self.assertEqual(
                    f.collect_quotes(NOW + timedelta(seconds=delay), True, self.p), {}
                )
            self.assertEqual(reader.call_count, 1)
            self.assertEqual(master.call_count, 1)

    def test_missing_master_never_guesses_or_repeats(self):
        def get(name, front, now):
            self.assertEqual(name, X)
            return quote(name, now), now

        reader = Mock(side_effect=get)
        with (
            patch.dict(os.environ, {"KAI_KIS_MARKET_FEED": "1"}),
            patch.object(f, "_reader", return_value=reader),
            patch.object(f, "_master", side_effect=ValueError) as master,
        ):
            for delay in (0, 61, 1000):
                self.assertEqual(
                    list(
                        f.collect_quotes(NOW + timedelta(seconds=delay), True, self.p)
                    ),
                    [X],
                )
            self.assertEqual(reader.call_count, 3)
            self.assertEqual(master.call_count, 1)

    def test_keep_provider_bar_clock_without_assuming_its_meaning(self):
        for name in (F, X):
            item = f._decode(quote(name, NOW), name, FRONT, NOW, NOW)
            self.assertEqual(item["provider_stamp"], "20270104101100")
            self.assertEqual(item["received_at"], NOW.isoformat())

    def test_http_path_shared_limit_get_only_no_invalidation(self):
        import httpx

        config = Mock(kis_app_key="test", kis_app_secret="test")
        cache = Mock()
        cache.load_failure.return_value = None
        cache.load_token.return_value = Mock(
            access_token="test", expires_at=NOW + timedelta(days=365)
        )
        limiter = Mock()
        client = Mock()
        client.build_request.side_effect = httpx.Request
        client.send.return_value = httpx.Response(
            500, request=httpx.Request("GET", f.ORIGIN), json={"rt_cd": "1"}
        )
        with (
            patch.object(httpx, "Client") as cls,
            patch.object(f, "_clock", return_value=NOW),
        ):
            cls.return_value.__enter__.return_value = client
            get = f._transport(cache, limiter, config)
            with self.assertRaises(f.Suspend):
                get(F, FRONT, NOW)
        limiter.wait.assert_called_once()
        request = client.send.call_args.args[0]
        self.assertEqual(request.method, "GET")
        self.assertIn("/quotations/", request.url.path)
        self.assertEqual(request.url.host, "openapi.koreainvestment.com")
        self.assertEqual(
            [call[0] for call in cache.method_calls], ["load_failure", "load_token"]
        )
