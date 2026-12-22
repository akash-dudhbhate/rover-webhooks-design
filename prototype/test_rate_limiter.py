"""Tests for rate_limiter.py — deterministic via fake clocks."""

import threading
import unittest

from rate_limiter import (
    CentralLeaseStore,
    GCRALimiter,
    LeasedNodeLimiter,
    SlidingWindowCounter,
    TokenBucket,
    simulate_distributed,
)


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


class TestTokenBucket(unittest.TestCase):
    def test_burst_then_reject(self):
        b = TokenBucket(10, 5, clock=FakeClock())
        self.assertEqual([b.allow() for _ in range(7)],
                         [True] * 5 + [False] * 2)

    def test_refill_over_time(self):
        c = FakeClock()
        b = TokenBucket(10, 5, clock=c)
        for _ in range(5):
            b.allow()
        c.advance(0.3)  # 3 tokens
        self.assertEqual([b.allow() for _ in range(4)],
                         [True, True, True, False])

    def test_refill_capped_at_burst(self):
        c = FakeClock()
        b = TokenBucket(10, 5, clock=c)
        b.allow()
        c.advance(100)  # would be 1000 tokens uncapped
        self.assertEqual(b.tokens, 5)

    def test_retry_after(self):
        c = FakeClock()
        b = TokenBucket(10, 1, clock=c)
        self.assertEqual(b.retry_after(), 0.0)
        b.allow()
        self.assertAlmostEqual(b.retry_after(), 0.1)
        c.advance(0.1)
        self.assertTrue(b.allow())

    def test_cost(self):
        b = TokenBucket(10, 10, clock=FakeClock())
        self.assertTrue(b.allow(cost=7))
        self.assertFalse(b.allow(cost=4))
        self.assertTrue(b.allow(cost=3))

    def test_clock_backwards_no_free_tokens(self):
        c = FakeClock(1000.0)
        b = TokenBucket(10, 5, clock=c)
        for _ in range(5):
            b.allow()
        c.t = 900.0  # NTP step backwards
        self.assertFalse(b.allow())

    def test_concurrent_exact_burst(self):
        b = TokenBucket(0.001, 1000)  # negligible refill during test
        results = []
        lock = threading.Lock()

        def hammer():
            local = sum(b.allow() for _ in range(500))
            with lock:
                results.append(local)

        threads = [threading.Thread(target=hammer) for _ in range(8)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(sum(results), 1000)  # never overshoots, even raced


class TestGCRA(unittest.TestCase):
    def test_burst_then_reject(self):
        g = GCRALimiter(10, 5, clock=FakeClock())
        self.assertEqual([g.allow() for _ in range(7)],
                         [True] * 5 + [False] * 2)

    def test_steady_rate(self):
        c = FakeClock()
        g = GCRALimiter(10, 1, clock=c)  # strict pacing, no burst
        self.assertTrue(g.allow())
        self.assertFalse(g.allow())
        c.advance(0.1)
        self.assertTrue(g.allow())
        self.assertFalse(g.allow())

    def test_retry_after(self):
        c = FakeClock()
        g = GCRALimiter(10, 1, clock=c)
        g.allow()
        self.assertAlmostEqual(g.retry_after(), 0.1)

    def test_matches_token_bucket_on_same_trace(self):
        # Same arrival trace -> GCRA and token bucket must agree.
        trace = [0, 0, 0, 0, 0, 0, 0.05, 0.1, 0.1, 0.2, 0.35, 1.0, 1.0, 1.0]
        c1, c2 = FakeClock(0), FakeClock(0)
        bucket = TokenBucket(10, 5, clock=c1)
        gcra = GCRALimiter(10, 5, clock=c2)
        for t in trace:
            c1.t = c2.t = t
            self.assertEqual(bucket.allow(), gcra.allow(), f"t={t}")


class TestSlidingWindowCounter(unittest.TestCase):
    def test_limit_within_window(self):
        s = SlidingWindowCounter(5, 60, clock=FakeClock(0))
        self.assertEqual([s.allow() for _ in range(7)],
                         [True] * 5 + [False] * 2)

    def test_no_boundary_double_burst(self):
        # Fixed window would allow 5 at t=59 and 5 more at t=60 (10 in 2s).
        # Sliding counter at t=60: prev=5 weighted ~5 -> still limited.
        c = FakeClock(59)
        s = SlidingWindowCounter(5, 60, clock=c)
        for _ in range(5):
            self.assertTrue(s.allow())
        c.t = 60
        self.assertFalse(s.allow())
        c.t = 90  # halfway: prev weight 0.5 -> estimate 2.5, room for 2-3
        admitted = sum(s.allow() for _ in range(5))
        self.assertIn(admitted, (2, 3))

    def test_old_windows_forgotten(self):
        c = FakeClock(0)
        s = SlidingWindowCounter(5, 60, clock=c)
        for _ in range(5):
            s.allow()
        c.t = 1000  # many windows later
        self.assertTrue(s.allow())
        self.assertAlmostEqual(s.estimate(), 1.0)


class TestLeasedDistributed(unittest.TestCase):
    def test_never_exceeds_global_limit(self):
        # Frozen clock: global budget is exactly burst=10,000 tokens.
        c = FakeClock()
        r = simulate_distributed(nodes=20, requests_per_node=2000,
                                 rate_per_sec=1, burst=10_000, chunk=100,
                                 clock=c)
        self.assertLessEqual(r.admitted, 10_000)
        self.assertLessEqual(r.granted, 10_000)
        # Under-admission bounded by stranded leases: <= N*chunk.
        self.assertGreaterEqual(r.admitted, 10_000 - 20 * 100)
        self.assertEqual(r.admitted + r.rejected, 40_000)

    def test_central_calls_reduced_by_chunk(self):
        c = FakeClock()
        r = simulate_distributed(nodes=10, requests_per_node=1000,
                                 rate_per_sec=1, burst=100_000, chunk=250,
                                 clock=c)
        self.assertEqual(r.admitted, 10_000)
        # ~ admissions/chunk lease calls, not one per request.
        self.assertLessEqual(r.lease_calls, 10_000 // 250 + 10)

    def test_single_node_exact(self):
        c = FakeClock()
        store = CentralLeaseStore(1, 50, clock=c)
        node = LeasedNodeLimiter(store, chunk=10)
        admitted = sum(node.allow() for _ in range(80))
        self.assertEqual(admitted, 50)

    def test_refill_allows_more_after_time(self):
        c = FakeClock()
        store = CentralLeaseStore(100, 100, clock=c)  # 100/s
        node = LeasedNodeLimiter(store, chunk=50)
        self.assertEqual(sum(node.allow() for _ in range(150)), 100)
        c.advance(1.0)  # +100 tokens
        self.assertEqual(sum(node.allow() for _ in range(150)), 100)

    def test_stranded_bound(self):
        c = FakeClock()
        store = CentralLeaseStore(1, 100_000, clock=c)
        nodes = [LeasedNodeLimiter(store, chunk=100) for _ in range(5)]
        for n in nodes:
            n.allow()  # each leases 100, uses 1, strands 99
        self.assertEqual(sum(n.stranded for n in nodes), 5 * 99)
        self.assertLessEqual(sum(n.stranded for n in nodes), 5 * 100)

    def test_hot_node_cannot_starve_beyond_global(self):
        # One greedy node + one quiet node share one global budget;
        # total admitted still <= global burst (fairness needs per-key
        # buckets in production — documented in the design doc).
        c = FakeClock()
        r = simulate_distributed(nodes=2, requests_per_node=5000,
                                 rate_per_sec=1, burst=3000, chunk=100,
                                 clock=c)
        self.assertLessEqual(r.admitted, 3000)

    def test_invalid_args(self):
        with self.assertRaises(ValueError):
            TokenBucket(0, 5)
        with self.assertRaises(ValueError):
            GCRALimiter(10, 0)
        with self.assertRaises(ValueError):
            LeasedNodeLimiter(CentralLeaseStore(1, 10), chunk=0)


if __name__ == "__main__":
    unittest.main()
