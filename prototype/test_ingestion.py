"""Tests for the ingestion prototype. Run: python3 -m unittest -v"""
import time
import unittest

from ingestion import (BloomFilter, DedupeStore, IngestionService,
                       TokenBucket, sign, verify_signature)

SECRET = b"test-secret"
NOW = 1_800_000_000.0


def make_service(**kw):
    return IngestionService(secrets={"sender-a": SECRET}, **kw)


def post(svc, key="evt-1", body=b'{"type":"ping"}', sender="sender-a",
         ts=None, now=NOW, secret=SECRET):
    ts = int(now) if ts is None else ts
    return svc.accept(sender, key, body, sign(secret, ts, body), ts, now=now)


class TestHmac(unittest.TestCase):
    def test_valid_signature(self):
        body = b"hello"
        self.assertTrue(verify_signature(
            SECRET, int(NOW), body, sign(SECRET, int(NOW), body), now=NOW))

    def test_tampered_body_rejected(self):
        sig = sign(SECRET, int(NOW), b"hello")
        self.assertFalse(verify_signature(SECRET, int(NOW), b"evil", sig, now=NOW))

    def test_wrong_secret_rejected(self):
        body = b"hello"
        sig = sign(b"other", int(NOW), body)
        self.assertFalse(verify_signature(SECRET, int(NOW), body, sig, now=NOW))

    def test_replay_old_timestamp_rejected(self):
        body = b"hello"
        old = int(NOW) - 10_000
        self.assertFalse(verify_signature(
            SECRET, old, body, sign(SECRET, old, body), now=NOW))


class TestBloom(unittest.TestCase):
    def test_no_false_negatives(self):
        bf = BloomFilter(capacity=10_000)
        keys = [f"key-{i}" for i in range(5_000)]
        for k in keys:
            bf.add(k)
        self.assertTrue(all(k in bf for k in keys))

    def test_false_positive_rate_sane(self):
        bf = BloomFilter(capacity=10_000, fp_rate=0.01)
        for i in range(10_000):
            bf.add(f"in-{i}")
        fp = sum(f"out-{i}" in bf for i in range(10_000))
        self.assertLess(fp, 500)          # expect ~1% = 100, generous bound

    def test_sizing_math(self):
        bf = BloomFilter(capacity=10_000_000, fp_rate=0.01)
        self.assertAlmostEqual(bf.m / 8 / 1e6, 12.0, delta=1.0)  # ~12 MB
        self.assertGreaterEqual(bf.k, 5)


class TestDedupe(unittest.TestCase):
    def test_duplicate_detected(self):
        d = DedupeStore()
        self.assertFalse(d.check_and_add("s", "k1", now=NOW))
        self.assertTrue(d.check_and_add("s", "k1", now=NOW + 1))

    def test_same_key_different_sender_not_duplicate(self):
        d = DedupeStore()
        self.assertFalse(d.check_and_add("s1", "k", now=NOW))
        self.assertFalse(d.check_and_add("s2", "k", now=NOW))

    def test_expired_entry_treated_as_new(self):
        d = DedupeStore(ttl_s=60)
        self.assertFalse(d.check_and_add("s", "k", now=NOW))
        self.assertFalse(d.check_and_add("s", "k", now=NOW + 61))

    def test_bloom_fast_path_skips_exact_lookup(self):
        d = DedupeStore()
        for i in range(100):
            d.check_and_add("s", f"k{i}", now=NOW)
        self.assertEqual(d.exact_lookups, 0)   # all definitely-new


class TestRateLimiter(unittest.TestCase):
    def test_burst_then_refill(self):
        b = TokenBucket(rate=10.0, burst=3)
        self.assertTrue(all(b.allow(0.0) for _ in range(3)))
        self.assertFalse(b.allow(0.0))
        self.assertTrue(b.allow(0.1))          # 1 token refilled


class TestService(unittest.TestCase):
    def test_accept_then_duplicate_retry(self):
        svc = make_service()
        code, payload = post(svc)
        self.assertEqual((code, payload["status"]), (202, "accepted"))
        code, payload = post(svc)              # sender retry, same key
        self.assertEqual((code, payload["status"]), (202, "duplicate"))
        self.assertEqual(len(svc.log), 1)      # stored exactly once

    def test_bad_signature_401_nothing_stored(self):
        svc = make_service()
        code, _ = post(svc, secret=b"wrong")
        self.assertEqual(code, 401)
        self.assertEqual(len(svc.log), 0)

    def test_unknown_sender_401(self):
        svc = make_service()
        code, _ = post(svc, sender="nobody")
        self.assertEqual(code, 401)

    def test_oversized_413(self):
        svc = make_service(max_body=4)
        code, _ = post(svc, body=b"12345")
        self.assertEqual(code, 413)

    def test_rate_limited_429(self):
        svc = make_service(rate=0.0, burst=1)
        self.assertEqual(post(svc, key="a")[0], 202)
        self.assertEqual(post(svc, key="b")[0], 429)

    def test_process_success(self):
        svc = make_service()
        post(svc)
        seen = []
        stats = svc.process(lambda e: seen.append(e.idempotency_key))
        self.assertEqual(stats, {"processed": 1, "dlq": 0})
        self.assertEqual(seen, ["evt-1"])

    def test_poison_event_goes_to_dlq(self):
        svc = make_service()
        post(svc)
        def boom(_):
            raise RuntimeError("poison")
        stats = svc.process(boom, max_attempts=3)
        self.assertEqual(stats, {"processed": 0, "dlq": 1})
        self.assertEqual(svc.dlq[0].attempts, 3)
        self.assertEqual(svc.dlq[0].last_error, "poison")

    def test_flaky_handler_eventually_succeeds(self):
        svc = make_service()
        post(svc)
        calls = {"n": 0}
        def flaky(_):
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("try again")
        stats = svc.process(flaky, max_attempts=5)
        self.assertEqual(stats["processed"], 1)
        self.assertEqual(calls["n"], 3)

    def test_backoff_sequence(self):
        seq = [IngestionService.backoff_s(i) for i in range(6)]
        self.assertEqual(seq, [1, 2, 4, 8, 16, 32])
        self.assertEqual(IngestionService.backoff_s(20), 300.0)  # capped


if __name__ == "__main__":
    unittest.main()
