import sqlite3
import unittest
from datetime import datetime, timedelta

from observe import persist, reactions, setup

D = datetime.fromisoformat("2026-12-30T10:00:00+09:00")


def at(seconds):
    return D + timedelta(seconds=seconds)


def event(i=1, revision=0, title="public title", published=True):
    return {
        "id": i,
        "url_hash": "a" * 64,
        "title": title,
        "published_at": at(-70) if published else None,
        "first_seen_at": at(0),
        "created_at": at(1),
        "updated_at": at(revision or 1),
    }


def market(t, value, valid=True):
    leg = {
        "provider_observed_at": at(t).isoformat(),
        "collected_at": at(t + 1).isoformat(),
        "status": "ready",
        "observation_payload_match": valid,
    }
    return {
        "markets": {
            "kospi": {
                "value": value,
                "index_code": "0001",
                "index_leg": leg,
                "provider_observed_at": leg["provider_observed_at"],
            }
        }
    }


class Capture(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        setup(self.db)
        self.addCleanup(self.db.close)

    def record(self, t, articles=(), tick=None):
        persist(self.db, articles, tick or {}, at(t))

    def result(self, t, idx=0):
        return list(reactions(self.db, at(t), at(-120)))[idx]

    def test_strict_clock_and_deduplication(self):
        self.record(-1, tick=market(-5, 100))
        self.record(20, [event(), event(2)])
        self.record(40, [event()])
        self.assertEqual(list(reactions(self.db, at(19), at(-120))), [])
        self.record(320, tick=market(301, 105))
        row = self.result(319)
        self.assertEqual(row["kospi"]["before"]["value"], 100)
        self.assertIsNone(row["kospi"]["m5"]["return_pct"])
        rows = list(reactions(self.db, at(321), at(-120)))
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(rows[0]["kospi"]["m5"]["return_pct"], 5)
        self.assertEqual(rows[0]["kospi"]["m30"]["status"], "pending")
        self.assertNotIn("title", rows[0])

    def test_stale_partial_and_unknown_sources(self):
        self.record(-1, tick=market(-300, 100))
        self.record(10, [event()], market(5, 100))
        self.record(310, tick=market(301, 90, False))
        row = self.result(5000)
        self.assertEqual(row["kospi"]["before"]["status"], "unavailable")
        self.assertIsNone(row["kospi"]["m5"]["return_pct"])
        self.assertIsNone(row["kosdaq"]["m60"]["return_pct"])
        self.assertEqual(row["usdkrw"], "no_intraday_source")
        self.assertEqual(row["kospi200_future"], "no_intraday_source")

    def test_revisions_never_replace_earlier_evidence(self):
        self.record(20, [event()])
        self.record(100, [event(1, 75, "changed")])
        rows = list(reactions(self.db, at(101), at(-120)))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0], self.result(90))
        self.assertNotEqual(rows[0]["headline_hash"], rows[1]["headline_hash"])
        self.assertGreater(rows[1]["anchor"], rows[0]["anchor"])

    def test_unknown_and_future_news_ineligible(self):
        self.record(5, [event(published=False)])
        newer = event(2, title="future")
        newer["first_seen_at"] = at(40)
        self.record(25, [newer])
        self.assertEqual(list(reactions(self.db, at(90), at(-120))), [])

    def test_genuine_flat_and_late_capture(self):
        self.record(-10, tick=market(-15, 100))
        self.record(15, [event()])
        self.record(306, tick=market(301, 100))
        self.record(1999, tick=market(1800, 99))
        self.record(3611, tick=market(3610, 98))
        r = self.result(3800)
        self.assertEqual(r["kospi"]["m5"]["return_pct"], 0)
        self.assertIsNone(r["kospi"]["m30"]["return_pct"])
        self.assertAlmostEqual(r["kospi"]["m60"]["return_pct"], -2)


class LocalAdapter(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        setup(self.db)
        self.addCleanup(self.db.close)

    def test_unconfirmed_clock_kept_out_of_reactions(self):
        bar = {
            "provider_stamp": "20261230100000",
            "source": "KIS-X-KMB-1m",
            "instrument": "USDKRW",
            "source_time": at(60).isoformat(),
            "received_at": at(63).isoformat(),
            "value": 1324,
        }
        for t in (65, 68):
            s = persist(self.db, [], {}, at(t), {"usdkrw": bar})
            self.assertEqual(s["usdkrw"], "clock_unverified")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM marks").fetchone()[0], 0)
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM unverified_bars").fetchone()[0], 1
        )

    def sample(self, t, rate, fut, code="A01603", expiry="2027-03-11"):
        both = {
            "source_time": at(t - 3).isoformat(),
            "received_at": at(t - 1).isoformat(),
            "source": "feed",
        }
        quotes = {
            "usdkrw": dict(both, value=rate, instrument="USDKRW"),
            "kospi200_future": dict(
                both, value=fut, instrument=code, expiry=expiry, underlying="KOSPI200"
            ),
        }
        return persist(self.db, [], {}, at(t), quotes)

    def test_adapters_reject_future_observations_expired_contracts_and_rolls(self):
        self.sample(-5, 1500, 400)
        persist(self.db, [event()], {}, at(10))
        self.sample(309, 1515, 450, code="A01606", expiry="2027-06-10")
        states = self.sample(1810, 1505, 400, expiry="2026-12-01")
        self.assertNotEqual(states["kospi200_future"], "observed")
        r = next(iter(reactions(self.db, at(1811), at(-20))))
        self.assertIsNone(r["kospi200_future"]["m5"]["return_pct"])
        self.assertAlmostEqual(r["usdkrw"]["m5"]["return_pct"], 1)
        self.assertEqual(r["kospi200_future"]["m5"]["status"], "source_changed")
        self.assertIsNone(r["kospi200_future"]["m30"]["return_pct"])
        invalid = {
            "source_time": at(1910),
            "received_at": at(1911),
            "source": "feed",
            "instrument": "USDKRW",
            "value": 1500,
        }
        self.assertEqual(
            persist(self.db, [], {}, at(1900), {"usdkrw": invalid})["usdkrw"],
            "clock_conflict",
        )

    def test_reject_group_readable_symlink_and_invalid_adapter(self):
        import tempfile
        from pathlib import Path

        from observe import read_quotes

        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "quotes.json"
            self.assertEqual(read_quotes(p), {})
            p.write_text('{"usdkrw":{"value":1500}}')
            p.chmod(0o644)
            self.assertEqual(read_quotes(p), {})
            p.chmod(0o600)
            self.assertEqual(read_quotes(p)["usdkrw"]["value"], 1500)
            q = p.with_name("symlink")
            q.symlink_to(p)
            self.assertEqual(read_quotes(q), {})
            p.write_text("invalid")
            self.assertEqual(read_quotes(p), {})


class Retrieval(unittest.TestCase):
    def test_collection_start_does_not_backdate_headline(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        setup(db)
        e = event()
        e.update(created_at=at(31), updated_at=at(31))
        persist(db, [e], {}, at(42))
        row = next(iter(reactions(db, at(45), at(-1))))
        self.assertEqual(datetime.fromisoformat(row["anchor"]), at(31))
        self.assertEqual(datetime.fromisoformat(row["first_seen"]), at(0))

    def test_poll_avoids_repeat_offhours(self):
        from observe import due

        self.assertTrue(due(at(10), at(10) - timedelta(seconds=54)))
        off = at(60 * 60 * 10)
        self.assertFalse(due(off, off - timedelta(seconds=240)))
        self.assertTrue(due(off, off - timedelta(seconds=301)))


class OfflineJob(unittest.TestCase):
    def test_restart_cursor_is_incremental_and_model_is_not_invoked(self):
        import io
        from contextlib import redirect_stdout
        from unittest.mock import patch

        from observe import capture

        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        r = event(i=20)
        with (
            patch(
                "observe.read_inputs", side_effect=[([r], {}, 20, 0), ([r], {}, 20, 20)]
            ) as reader,
            patch("observe.read_quotes", return_value={}),
            redirect_stdout(io.StringIO()),
        ):
            capture(db, True)
            capture(db, True)
            self.assertEqual(reader.call_args.args, (20, 19))
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM articles").fetchone()[0], 1
            )

    def test_rolled_back_capture_keeps_the_watermark(self):
        from unittest.mock import patch

        from observe import capture

        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        with (
            patch("observe.read_inputs", return_value=([event()], {}, 1, 0)),
            patch("observe.read_quotes", return_value={}),
            patch("observe.store_mark", side_effect=RuntimeError),
            self.assertRaises(RuntimeError),
        ):
            capture(db, True)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM cursor").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM articles").fetchone()[0], 0)


class Integration(unittest.TestCase):
    def test_no_external_requests_off_hours_or_on_unverified_snapshot(self):
        from unittest.mock import patch

        import observe

        with patch("observe.fetch_intraday", return_value={}) as adapter:
            observe.live_quotes({}, at(0))
            observe.live_quotes(market(0, 123, False), at(1))
            observe.live_quotes(market(0, 123), at(500))
            adapter.assert_not_called()

    def test_feed_failure_preserves_local_marks(self):
        from unittest.mock import patch

        import observe

        with patch("observe.fetch_intraday", side_effect=TimeoutError) as adapter:
            self.assertEqual(observe.live_quotes(market(0, 123), at(1)), {})
            adapter.assert_called_once()

    def test_future_snapshot_is_not_accepted(self):
        from unittest.mock import patch

        import observe

        with patch("observe.fetch_intraday") as adapter:
            observe.live_quotes(market(1, 123), at(0))
            adapter.assert_not_called()
