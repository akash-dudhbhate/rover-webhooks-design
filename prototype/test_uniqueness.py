"""Tests for uniqueness.py."""

import threading
import unittest

from uniqueness import (
    ShardedUniquenessStore,
    normalize_email,
    normalize_username,
)


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


class TestNormalization(unittest.TestCase):
    def test_username_case_and_space(self):
        self.assertEqual(normalize_username("  Akash.D "), "akash.d")

    def test_username_fullwidth_unicode(self):
        # Full-width ＡＫＡＳＨ normalises (NFKC) to ascii akash.
        self.assertEqual(normalize_username("ＡＫＡＳＨ"), "akash")

    def test_username_invalid(self):
        for bad in ["ab", "a b c", "-abc", "a" * 31, ""]:
            with self.assertRaises(ValueError):
                normalize_username(bad)

    def test_email_case_and_idna(self):
        self.assertEqual(normalize_email(" Akash@Example.COM "),
                         "akash@example.com")
        # Unicode domain and its punycode form must collide.
        self.assertEqual(normalize_email("a@münchen.de"),
                         normalize_email("a@xn--mnchen-3ya.de"))

    def test_email_invalid(self):
        for bad in ["no-at", "a@b", "a b@c.com", "a@@c.com"]:
            with self.assertRaises(ValueError):
                normalize_email(bad)

    def test_email_dots_not_stripped(self):
        # Documented policy: dots are significant outside Gmail.
        self.assertNotEqual(normalize_email("a.b@x.com"),
                            normalize_email("ab@x.com"))


class TestStore(unittest.TestCase):
    def setUp(self):
        self.store = ShardedUniquenessStore(num_shards=16,
                                            bloom_capacity_per_shard=10_000)

    def test_check_then_claim_then_taken(self):
        self.assertTrue(self.store.check_available("username", "akash"))
        self.assertTrue(self.store.claim("username", "akash", "owner1"))
        self.assertFalse(self.store.check_available("username", "akash"))
        self.assertFalse(self.store.claim("username", "akash", "owner2"))

    def test_case_variants_collide(self):
        self.assertTrue(self.store.claim("username", "Akash", "o1"))
        self.assertFalse(self.store.claim("username", "AKASH", "o2"))
        self.assertFalse(self.store.check_available("email", "x@y.com")
                         and self.store.claim("email", "X@Y.COM", "o2")
                         and self.store.claim("email", "x@y.com", "o3"))

    def test_username_and_email_namespaces_separate(self):
        self.assertTrue(self.store.claim("username", "akash", "o1"))
        self.assertTrue(self.store.claim("email", "akash@x.com", "o1"))

    def test_reserved_names(self):
        self.assertFalse(self.store.check_available("username", "admin"))
        self.assertFalse(self.store.claim("username", "Admin", "o1"))

    def test_bloom_negative_skips_exact(self):
        for i in range(100):
            self.assertTrue(self.store.check_available("username", f"free{i}"))
        self.assertEqual(self.store.stats["bloom_negative"], 100)
        self.assertEqual(self.store.stats["exact_lookups"], 0)

    def test_bloom_false_positive_still_correct(self):
        # Tiny Bloom capacity -> many false positives; answers must stay
        # correct because exact store confirms every "maybe".
        tiny = ShardedUniquenessStore(num_shards=1, bloom_capacity_per_shard=10)
        for i in range(200):
            tiny.claim("username", f"taken{i}", "o")
        for i in range(200):
            self.assertFalse(tiny.check_available("username", f"taken{i}"))
        # A free name may hit exact lookup but must report available.
        self.assertTrue(tiny.check_available("username", "definitelyfree"))
        self.assertGreater(tiny.stats["exact_lookups"], 0)

    def test_concurrent_claim_exactly_one_winner(self):
        results = []
        lock = threading.Lock()

        def race(i):
            won = self.store.claim("username", "contested", f"owner{i}")
            with lock:
                results.append(won)

        threads = [threading.Thread(target=race, args=(i,)) for i in range(100)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(sum(results), 1)
        self.assertEqual(self.store.total_claimed, 1)

    def test_concurrent_distinct_all_win(self):
        results = []
        lock = threading.Lock()

        def claim(i):
            won = self.store.claim("username", f"user{i}", f"o{i}")
            with lock:
                results.append(won)

        threads = [threading.Thread(target=claim, args=(i,)) for i in range(200)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(sum(results), 200)


class TestReservations(unittest.TestCase):
    def test_reserve_blocks_others_then_confirm(self):
        clock = FakeClock()
        s = ShardedUniquenessStore(clock=clock)
        self.assertTrue(s.reserve("username", "akash", "tok1", ttl_s=900))
        self.assertFalse(s.check_available("username", "akash"))
        self.assertFalse(s.claim("username", "akash", "other"))
        self.assertFalse(s.confirm_reservation("username", "akash",
                                               "wrong-token", "o1"))
        self.assertTrue(s.confirm_reservation("username", "akash", "tok1", "o1"))
        self.assertFalse(s.check_available("username", "akash"))

    def test_reservation_expires(self):
        clock = FakeClock()
        s = ShardedUniquenessStore(clock=clock)
        self.assertTrue(s.reserve("username", "akash", "tok1", ttl_s=60))
        clock.t += 61
        self.assertTrue(s.check_available("username", "akash"))
        self.assertTrue(s.claim("username", "akash", "o2"))
        self.assertFalse(s.confirm_reservation("username", "akash", "tok1", "o1"))

    def test_release(self):
        s = ShardedUniquenessStore()
        s.reserve("username", "akash", "tok1")
        s.release_reservation("username", "akash", "tok1")
        self.assertTrue(s.check_available("username", "akash"))
        self.assertTrue(s.claim("username", "akash", "o1"))


if __name__ == "__main__":
    unittest.main()
