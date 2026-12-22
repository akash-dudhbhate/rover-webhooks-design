"""Edge-case audit tests: concurrency, boundaries, skew, unicode.

Run: python3 -m unittest test_edge_cases -v
"""
import threading
import unittest

from ingestion import (BloomFilter, DedupeStore, IngestionService,
                       TokenBucket as IngestBucket, sign, verify_signature)
from rate_limiter import (CentralLeaseStore, GCRALimiter,
                          SlidingWindowCounter, TokenBucket)
from uniqueness import (ShardedUniquenessStore, normalize_email,
                        normalize_username)

SECRET = b"edge-secret"
NOW = 1_800_000_000.0


def post(svc, key="evt-1", body=b'{"type":"ping"}', sender="sender-a",
         ts=None, now=NOW):
    ts = int(now) if ts is None else ts
    return svc.accept(sender, key, body, sign(SECRET, ts, body), ts, now=now)


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


class TestIngestionEdges(unittest.TestCase):
    def svc(self, **kw):
        return IngestionService(secrets={"sender-a": SECRET}, **kw)

    def test_empty_body_400_nothing_stored(self):
        svc = self.svc()
        self.assertEqual(post(svc, body=b"")[0], 400)
        self.assertEqual(len(svc.log), 0)

    def test_empty_idempotency_key_400(self):
        self.assertEqual(post(self.svc(), key="")[0], 400)

    def test_body_exactly_at_cap_accepted_one_over_rejected(self):
        svc = self.svc(max_body=8)
        self.assertEqual(post(svc, key="a", body=b"12345678")[0], 202)
        self.assertEqual(post(svc, key="b", body=b"123456789")[0], 413)

    def test_unicode_body_and_key(self):
        svc = self.svc()
        body = '{"msg":"नमस्ते 🌍"}'.encode()
        code, payload = post(svc, key="कुंजी-१", body=body)
        self.assertEqual((code, payload["status"]), (202, "accepted"))
        code, payload = post(svc, key="कुंजी-१", body=body)
        self.assertEqual(payload["status"], "duplicate")
        self.assertEqual(len(svc.log), 1)

    def test_duplicate_returns_original_ingest_id(self):
        svc = self.svc()
        _, first = post(svc)
        _, dup = post(svc)
        self.assertEqual(dup["ingest_id"], first["ingest_id"])

    def test_concurrent_retries_stored_once(self):
        svc = self.svc(rate=10_000, burst=10_000)
        results, lock = [], threading.Lock()

        def race():
            code, payload = post(svc)
            with lock:
                results.append(payload["status"])

        threads = [threading.Thread(target=race) for _ in range(50)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(results.count("accepted"), 1)
        self.assertEqual(results.count("duplicate"), 49)
        self.assertEqual(len(svc.log), 1)

    def test_concurrent_distinct_keys_unique_ids(self):
        svc = self.svc(rate=10_000, burst=10_000)
        ids, lock = [], threading.Lock()

        def send(i):
            _, payload = post(svc, key=f"evt-{i}")
            with lock:
                ids.append(payload["ingest_id"])

        threads = [threading.Thread(target=send, args=(i,))
                   for i in range(100)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(len(set(ids)), 100)

    def test_timestamp_exactly_at_tolerance_boundary(self):
        body = b"x"
        ts = int(NOW) - 300
        self.assertTrue(verify_signature(
            SECRET, ts, body, sign(SECRET, ts, body), now=NOW))
        ts = int(NOW) - 301
        self.assertFalse(verify_signature(
            SECRET, ts, body, sign(SECRET, ts, body), now=NOW))
        ts = int(NOW) + 300  # sender clock ahead: same window
        self.assertTrue(verify_signature(
            SECRET, ts, body, sign(SECRET, ts, body), now=NOW))

    def test_dedupe_ttl_boundary_exclusive(self):
        d = DedupeStore(ttl_s=60)
        self.assertFalse(d.check_and_add("s", "k", now=NOW))
        self.assertTrue(d.check_and_add("s", "k", now=NOW + 59.999))
        self.assertFalse(d.check_and_add("s", "k", now=NOW + 60))

    def test_ingest_bucket_clock_backwards_no_free_tokens(self):
        b = IngestBucket(rate=1.0, burst=100)
        self.assertTrue(all(b.allow(1000.0) for _ in range(100)))
        self.assertFalse(b.allow(1000.0))
        b.allow(900.0)               # NTP step backwards
        self.assertFalse(b.allow(1000.0))  # returning mints nothing
        self.assertTrue(b.allow(1001.0))   # 1 real second = 1 token

    def test_bloom_invalid_fp_rate_rejected(self):
        for bad in (0, 1, -0.5, 1.5):
            with self.assertRaises(ValueError):
                BloomFilter(capacity=100, fp_rate=bad)


class TestRateLimiterEdges(unittest.TestCase):
    def test_bucket_backwards_then_forwards_no_free_tokens(self):
        clock = FakeClock()
        b = TokenBucket(rate_per_sec=1, burst=100, clock=clock)
        self.assertTrue(all(b.allow() for _ in range(100)))
        clock.t = 900.0
        self.assertFalse(b.allow())
        clock.t = 1000.0
        self.assertFalse(b.allow())   # no time actually passed
        clock.t = 1001.0
        self.assertTrue(b.allow())

    def test_gcra_clock_backwards_no_extra_admissions(self):
        clock = FakeClock()
        g = GCRALimiter(rate_per_sec=1, burst=2, clock=clock)
        self.assertTrue(g.allow())
        self.assertTrue(g.allow())
        self.assertFalse(g.allow())
        clock.t = 0.0                 # huge backwards step
        self.assertFalse(g.allow())
        clock.t = 1001.0
        self.assertTrue(g.allow())

    def test_sliding_window_clock_backwards_ignored(self):
        clock = FakeClock(1000.0)
        sw = SlidingWindowCounter(limit=2, window_sec=60, clock=clock)
        self.assertTrue(sw.allow())
        self.assertTrue(sw.allow())
        self.assertFalse(sw.allow())
        clock.t = 100.0               # backwards: must not reset counts
        self.assertFalse(sw.allow())

    def test_concurrent_leases_never_overgrant(self):
        clock = FakeClock()
        store = CentralLeaseStore(rate_per_sec=0.001, burst=1000,
                                  clock=clock)
        grants, lock = [], threading.Lock()

        def lease():
            g = store.lease(100)
            with lock:
                grants.append(g)

        threads = [threading.Thread(target=lease) for _ in range(50)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertLessEqual(sum(grants), 1000)
        self.assertEqual(sum(grants), store.granted_total)


class TestUniquenessEdges(unittest.TestCase):
    def test_reservation_ttl_boundary(self):
        clock = FakeClock()
        store = ShardedUniquenessStore(num_shards=4, clock=clock)
        self.assertTrue(store.reserve("username", "akash_x", "tok", ttl_s=60))
        clock.t += 59
        self.assertFalse(store.check_available("username", "akash_x"))
        clock.t += 1                  # exactly at expiry: free again
        self.assertTrue(store.check_available("username", "akash_x"))
        self.assertFalse(store.confirm_reservation(
            "username", "akash_x", "tok", "owner-1"))

    def test_invalid_reserve_and_claim_args(self):
        store = ShardedUniquenessStore(num_shards=4)
        with self.assertRaises(ValueError):
            store.reserve("username", "akash_x", "tok", ttl_s=0)
        with self.assertRaises(ValueError):
            store.claim("username", "akash_x", "")

    def test_unicode_email_domain_idna_collision(self):
        self.assertEqual(normalize_email("a@münchen.de"),
                         normalize_email("a@xn--mnchen-3ya.de"))


class TestLineReviewRegressions(unittest.TestCase):
    """Found by line-by-line review 22 Dec 2026 (see AUDIT.md)."""

    def test_nonfinite_integer_args_raise_valueerror_not_overflow(self):
        for bad in (float("inf"), float("-inf"), float("nan"), "10", None):
            with self.assertRaises(ValueError):
                BloomFilter(bad)
            with self.assertRaises(ValueError):
                GCRALimiter(1, bad)
            with self.assertRaises(ValueError):
                CentralLeaseStore(1, 10).lease(bad)
            with self.assertRaises(ValueError):
                ShardedUniquenessStore(num_shards=bad)

    def test_backoff_huge_attempt_caps_without_overflow(self):
        self.assertEqual(IngestionService.backoff_s(10_000), 300.0)
        self.assertEqual(IngestionService.backoff_s(0), 1.0)

    def test_verify_signature_rejects_bool_and_nonfinite_timestamp(self):
        sig = sign(SECRET, 1, b"x")
        self.assertFalse(verify_signature(SECRET, True, b"x", sig, now=1))
        self.assertFalse(verify_signature(
            SECRET, float("inf"), b"x", sig, now=1))

    def test_normalizers_reject_nonstring_and_oversize(self):
        with self.assertRaises(ValueError):
            normalize_username(None)
        with self.assertRaises(ValueError):
            normalize_email(None)
        with self.assertRaises(ValueError):
            normalize_email("a" * 65 + "@example.com")


    def test_uncovered_validation_and_retry_paths(self):
        with self.assertRaises(ValueError):
            IngestionService(secrets={}, max_body=0)
        with self.assertRaises(ValueError):
            IngestionService(secrets={}, rate=float("nan"))
        self.assertEqual(GCRALimiter(10, 5).retry_after(), 0.0)
        with self.assertRaises(ValueError):
            normalize_email("a@" + "a" * 64 + ".com")
        # Reservation confirmed after a direct claim took the name.
        store = ShardedUniquenessStore(num_shards=4)
        self.assertTrue(store.reserve("username", "race_name", "tok"))
        store._shard_for("u:race_name").exact["u:race_name"] = "other"
        self.assertFalse(store.confirm_reservation(
            "username", "race_name", "tok", "owner-1"))


if __name__ == "__main__":
    unittest.main()
