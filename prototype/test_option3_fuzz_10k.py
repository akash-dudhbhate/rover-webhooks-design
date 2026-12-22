"""Option 3 fuzz/property tests for rate_limiter.py only: 10,800 cases.

Counting, honestly: every generated case is registered as its own
``unittest`` test method (``test_<category>_<index>``), so the count in
``python3 -m unittest`` output is the real number of cases executed --
no subTest inflation. ``CASE_COUNTS`` sums to 10,800 and a meta-test
asserts the registered method count matches it exactly (10,801 tests
run in total including that meta-test).

All randomness is seeded per case (``random.Random(BASE + cat*1e6 + i)``),
so every run is deterministic and any failure reproduces from its name.
Stdlib only, no sleeps, no network; clocks are injected fakes. Dyadic
rates/time-steps are used wherever exact float equality is asserted.

Coverage (rate_limiter.py only): TokenBucket vs a reference model
(traces with clock skew, random costs, retry_after, fractional and
100M/min-scale parameters, invalid arguments), GCRALimiter vs a TAT
reference model and vs TokenBucket equivalence (including negative
clock starts and TAT crossing exactly 0), SlidingWindowCounter vs a
reference model (boundary double-burst, estimate decay/bounds, rollover,
backwards-skew clamping, decimal windows), CentralLeaseStore /
LeasedNodeLimiter / simulate_distributed (never over-admit, stranded
bound ``admitted + stranded == granted``, refill, partial leases,
chunk=1 and chunk>burst extremes, hot-node starvation, lease
persistence, integral-float arguments), and seeded concurrency races
for all four limiter types.
"""

import math
import random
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

BASE_SEED = 2026122203

CASE_COUNTS = {
    "token_bucket": 2800,
    "gcra": 2400,
    "sliding": 2400,
    "leased": 2800,
    "concurrency": 400,
}
TOTAL_GENERATED = sum(CASE_COUNTS.values())  # 10,800

# Dyadic rates: 1/rate and refill products are exact in binary floats.
RATES = [0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0]


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = float(t)

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


def rng_for(category_index, i):
    return random.Random(BASE_SEED + category_index * 1_000_000 + i)


# --------------------------------------------------------- reference models
class BucketModel:
    """Reference token bucket with skew clamp (time never moves back)."""

    def __init__(self, rate, burst, t0):
        self.rate, self.burst = float(rate), float(burst)
        self.tokens, self.last = float(burst), float(t0)

    def _refill(self, t):
        if t > self.last:
            self.tokens = min(self.burst,
                              self.tokens + (t - self.last) * self.rate)
            self.last = t

    def allow(self, t, cost=1.0):
        self._refill(t)
        if self.tokens >= cost - 1e-9:
            self.tokens = max(0.0, self.tokens - cost)
            return True
        return False

    def balance(self, t):
        self._refill(t)
        return self.tokens


class GCRAModel:
    """Reference GCRA: TAT state, skew clamp, burst tolerance tau."""

    def __init__(self, rate, burst):
        self.interval = 1.0 / rate
        self.tau = (burst - 1) * self.interval
        self.tat = None
        self.last_seen = float("-inf")

    def allow(self, t):
        now = max(t, self.last_seen)
        self.last_seen = now
        if self.tat is None or now + 1e-9 >= self.tat - self.tau:
            base = self.tat if self.tat is not None else now
            self.tat = max(base, now) + self.interval
            return True
        return False

    def retry_after(self, t):
        if self.tat is None:
            return 0.0
        return max(0.0, (self.tat - self.tau) - max(t, self.last_seen))


class SlidingModel:
    """Reference weighted sliding-window counter with skew clamp."""

    def __init__(self, limit, window, t0):
        self.limit, self.window = int(limit), float(window)
        self.start = math.floor(t0 / self.window) * self.window
        self.curr = self.prev = 0
        self.last_seen = float(t0)

    def _roll(self, t):
        now = max(t, self.last_seen)
        self.last_seen = now
        start = math.floor(now / self.window) * self.window
        if start > self.start:
            self.prev = self.curr if round(
                (start - self.start) / self.window) == 1 else 0
            self.curr = 0
            self.start = start
        return now

    def estimate(self, t):
        now = self._roll(t)
        frac = min(1.0, max(0.0, (now - self.start) / self.window))
        return self.prev * (1.0 - frac) + self.curr

    def allow(self, t):
        if self.estimate(t) < self.limit:
            self.curr += 1
            return True
        return False


# ------------------------------------------------------------- token bucket
def token_bucket_case(i):
    def run(tc):
        rng = rng_for(1, i)
        mode = i % 10
        rate = rng.choice(RATES)
        burst = rng.randint(1, 32)
        if mode == 0:  # burst exact, then reject; retry_after exact
            clock = FakeClock(rng.choice([-1000.0, 0.0, 1000.0]))
            b = TokenBucket(rate, burst, clock=clock)
            tc.assertEqual(b.tokens, float(burst))
            tc.assertEqual(b.retry_after(), 0.0)
            tc.assertEqual([b.allow() for _ in range(burst + 3)],
                           [True] * burst + [False] * 3)
            tc.assertEqual(b.tokens, 0.0)
            tc.assertAlmostEqual(b.retry_after(), 1.0 / rate, places=12)
        elif mode == 1:  # random trace incl. skew vs reference model
            t, trace = 1000.0, [1000.0]
            for _ in range(rng.randint(10, 80)):
                t += rng.choice([0, 0.125, 0.25, 0.5, 1, 2, -0.5, -10])
                trace.append(t)
            clock = FakeClock(trace[0])
            b = TokenBucket(rate, burst, clock=clock)
            model = BucketModel(rate, burst, trace[0])
            admitted = 0
            for t in trace:
                clock.t = t
                got = b.allow()
                tc.assertEqual(got, model.allow(t), f"t={t}")
                admitted += got
                tc.assertGreaterEqual(b.tokens, 0.0)
                tc.assertLessEqual(b.tokens, burst)
                tc.assertAlmostEqual(b.tokens, model.balance(t), places=9)
            # Global bound: never more than burst + rate * elapsed.
            tc.assertLessEqual(admitted,
                               burst + rate * (max(trace) - trace[0]) + 1)
        elif mode == 2:  # random costs vs model; admitted cost bounded
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            model = BucketModel(rate, burst, clock.t)
            admitted_cost = 0.0
            t = clock.t
            for _ in range(rng.randint(10, 60)):
                t += rng.choice([0, 0.25, 0.5, 1])
                cost = rng.choice([0.5, 1, 1.5, 2, 3, burst])
                cost = min(cost, burst)
                clock.t = t
                got = b.allow(cost=cost)
                tc.assertEqual(got, model.allow(t, cost), f"t={t} cost={cost}")
                admitted_cost += cost if got else 0.0
            tc.assertLessEqual(admitted_cost,
                               burst + rate * (t - 1000.0) + 1e-6)
        elif mode == 3:  # refill exact, capped at burst after long idle
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            spent = rng.randint(0, burst)
            for _ in range(spent):
                tc.assertTrue(b.allow())
            dt = rng.choice([0.25, 0.5, 1, 2, 4]) / rate
            clock.advance(dt)
            expected = min(float(burst), burst - spent + rate * dt)
            tc.assertAlmostEqual(b.tokens, expected, places=9)
            clock.advance(100_000)
            tc.assertEqual(b.tokens, float(burst))  # cap, no hoarding
        elif mode == 4:  # retry_after: half-wait rejects, full wait admits
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            cost = rng.randint(1, burst)
            tc.assertTrue(b.allow(cost=burst))  # drain fully
            wait = b.retry_after(cost=cost)
            tc.assertAlmostEqual(wait, cost / rate, places=12)
            tc.assertEqual(b.retry_after(cost=cost), wait)  # idempotent
            clock.advance(wait / 2)
            tc.assertFalse(b.allow(cost=cost))
            tc.assertAlmostEqual(b.retry_after(cost=cost), wait / 2, places=9)
            clock.advance(wait / 2)
            tc.assertTrue(b.allow(cost=cost))
        elif mode == 5:  # clock skew mints nothing, forwards resumes
            start = rng.choice([-500.0, 0.0, 1000.0])
            clock = FakeClock(start)
            b = TokenBucket(rate, burst, clock=clock)
            for _ in range(burst):
                tc.assertTrue(b.allow())
            for backwards in [start - 1, start - 1000, -10_000.0, start - 0.5]:
                clock.t = backwards
                tc.assertFalse(b.allow())
                tc.assertEqual(b.tokens, 0.0)
            clock.t = start
            tc.assertFalse(b.allow())
            clock.t = start + 1.0 / rate
            tc.assertTrue(b.allow())
            tc.assertFalse(b.allow())
        elif mode == 6:  # invalid constructor / cost arguments
            bad_ctor = rng.choice([
                (0, 5), (-1, 5), (float("nan"), 5), (float("inf"), 5),
                (True, 5), ("10", 5), (None, 5),
                (1, 0), (1, 0.5), (1, -3), (1, float("nan")),
                (1, float("inf")), (1, True), (1, "5"), (1, None),
            ])
            with tc.assertRaises(ValueError):
                TokenBucket(bad_ctor[0], bad_ctor[1], clock=FakeClock())
            b = TokenBucket(rate, burst, clock=FakeClock())
            bad_cost = rng.choice([0, -1, burst + 1, float("nan"),
                                   float("inf"), True, "1", None])
            with tc.assertRaises(ValueError):
                b.allow(cost=bad_cost)
            with tc.assertRaises(ValueError):
                b.retry_after(cost=bad_cost)
            tc.assertEqual(b.tokens, float(burst))  # nothing consumed
        elif mode == 7:  # fractional burst / half-token costs, exact
            frac_burst = burst + 0.5
            clock = FakeClock()
            b = TokenBucket(rate, frac_burst, clock=clock)
            model = BucketModel(rate, frac_burst, clock.t)
            t = clock.t
            for _ in range(rng.randint(10, 50)):
                t += rng.choice([0, 0.5 / rate, 1.0 / rate, 2.0 / rate])
                cost = rng.choice([0.5, 1.0, 1.5])
                clock.t = t
                tc.assertEqual(b.allow(cost=cost), model.allow(t, cost))
                tc.assertAlmostEqual(b.tokens, model.balance(t), places=9)
        elif mode == 8:  # 100M/min scale: huge rate/burst, cost == burst
            big_rate = rng.choice([2.0 ** 20, 2.0 ** 21, 1_666_667.0])
            big_burst = rng.choice([2 ** 20, 10_000_000])
            clock = FakeClock()
            b = TokenBucket(big_rate, big_burst, clock=clock)
            tc.assertTrue(b.allow(cost=big_burst))
            tc.assertFalse(b.allow())
            clock.advance(0.5)
            tc.assertAlmostEqual(b.tokens, big_rate / 2, delta=1.0)
            tc.assertTrue(b.allow(cost=big_rate / 2))
            clock.advance(3600)
            tc.assertEqual(b.tokens, float(big_burst))
        else:  # independence; tokens/retry_after never consume
            c1, c2 = FakeClock(), FakeClock()
            b1 = TokenBucket(rate, burst, clock=c1)
            b2 = TokenBucket(rate * 2, burst + 1, clock=c2)
            for _ in range(burst):
                tc.assertTrue(b1.allow())
            tc.assertFalse(b1.allow())
            tc.assertEqual(b2.tokens, float(burst + 1))  # untouched
            for _ in range(5):
                tc.assertEqual(b2.tokens, float(burst + 1))
                tc.assertEqual(b2.retry_after(), 0.0)
            tc.assertEqual([b2.allow() for _ in range(burst + 2)],
                           [True] * (burst + 1) + [False])
    return run


# --------------------------------------------------------------------- GCRA
def gcra_case(i):
    def run(tc):
        rng = rng_for(2, i)
        mode = i % 10
        rate = rng.choice(RATES)
        burst = rng.randint(1, 16)
        interval = 1.0 / rate
        if mode == 0:  # burst exact, reject, retry_after in (0, interval]
            clock = FakeClock(rng.choice([-100.0, 0.0, 1000.0]))
            g = GCRALimiter(rate, burst, clock=clock)
            tc.assertEqual(g.retry_after(), 0.0)
            tc.assertEqual([g.allow() for _ in range(burst + 2)],
                           [True] * burst + [False] * 2)
            wait = g.retry_after()
            tc.assertGreater(wait, 0)
            tc.assertLessEqual(wait, interval + 1e-9)
            clock.advance(wait)
            tc.assertTrue(g.allow())
        elif mode == 1:  # GCRA == token bucket on same trace (with skew)
            start = rng.choice([-100.0, 0.0, 1000.0])
            t, trace = start, [start]
            for _ in range(rng.randint(10, 100)):
                t += rng.choice([0, interval / 2, interval, 2 * interval,
                                 5 * interval, -interval, -10 * interval])
                trace.append(t)
            c1, c2 = FakeClock(start), FakeClock(start)
            bucket = TokenBucket(rate, burst, clock=c1)
            gcra = GCRALimiter(rate, burst, clock=c2)
            for t in trace:
                c1.t = c2.t = t
                tc.assertEqual(bucket.allow(), gcra.allow(), f"t={t}")
        elif mode == 2:  # strict pacing at burst=1, half-interval steps
            start = rng.choice([-1000.0, 0.0, 1000.0])
            clock = FakeClock(start)
            g = GCRALimiter(rate, 1, clock=clock)
            n = rng.randint(2, 40)
            admitted = 0
            for step in range(2 * n):
                clock.t = start + step * interval / 2
                admitted += g.allow()
            tc.assertEqual(admitted, n)  # steps 0, 2, 4, ..., 2n-2
        elif mode == 3:  # retry_after exact; half-wait still rejects
            clock = FakeClock()
            g = GCRALimiter(rate, burst, clock=clock)
            for _ in range(burst):
                tc.assertTrue(g.allow())
            tc.assertAlmostEqual(g.retry_after(), interval, places=12)
            clock.advance(interval / 2)
            tc.assertFalse(g.allow())
            tc.assertAlmostEqual(g.retry_after(), interval / 2, places=12)
            clock.advance(interval / 2)
            tc.assertTrue(g.allow())
        elif mode == 4:  # negative start; TAT crosses exactly 0.0
            # Start so the burst-th admission lands TAT exactly on 0:
            # start + burst*interval == 0. Then pacing must continue
            # from TAT=0, not restart (0.0 is a real timestamp).
            clock = FakeClock(-burst * interval)
            g = GCRALimiter(rate, burst, clock=clock)
            model = GCRAModel(rate, burst)
            t = clock.t
            for step in range(burst + 6):
                clock.t = t
                tc.assertEqual(g.allow(), model.allow(t), f"step={step}")
                tc.assertAlmostEqual(g.retry_after(), model.retry_after(t),
                                     places=12)
                t += interval
            # And a plain negative-clock drain/refill cycle.
            clock2 = FakeClock(-10_000.0)
            g2 = GCRALimiter(rate, burst, clock=clock2)
            tc.assertEqual([g2.allow() for _ in range(burst + 1)],
                           [True] * burst + [False])
            clock2.advance(interval)
            tc.assertTrue(g2.allow())
        elif mode == 5:  # long idle resets burst; repeated cycles
            clock = FakeClock()
            g = GCRALimiter(rate, burst, clock=clock)
            for _cycle in range(rng.randint(2, 5)):
                tc.assertEqual([g.allow() for _ in range(burst + 1)],
                               [True] * burst + [False])
                # Full burst needs idle >= burst intervals (TAT must
                # fall behind now); shorter idles only partly refill.
                clock.advance(rng.choice(
                    [burst, burst + 5, 100, 10_000]) * interval)
        elif mode == 6:  # invalid arguments; integral-float burst ok
            bad = rng.choice([
                (0, 5), (-1, 5), (float("nan"), 5), (float("inf"), 5),
                (True, 5), ("10", 5), (None, 5),
                (rate, 0), (rate, -1), (rate, 1.5), (rate, True),
                (rate, float("nan")), (rate, float("inf")), (rate, "5"),
            ])
            with tc.assertRaises(ValueError):
                GCRALimiter(bad[0], bad[1], clock=FakeClock())
            g = GCRALimiter(rate, float(burst), clock=FakeClock())
            tc.assertEqual([g.allow() for _ in range(burst + 1)],
                           [True] * burst + [False])
        elif mode == 7:  # random trace vs TAT model + admission bound
            start = rng.choice([-50.0, 0.0, 1000.0])
            clock = FakeClock(start)
            g = GCRALimiter(rate, burst, clock=clock)
            model = GCRAModel(rate, burst)
            t, admitted, max_t = start, 0, start
            for _ in range(rng.randint(10, 100)):
                t += rng.choice([0, interval / 4, interval / 2, interval,
                                 3 * interval, -interval])
                max_t = max(max_t, t)
                clock.t = t
                got = g.allow()
                tc.assertEqual(got, model.allow(t), f"t={t}")
                tc.assertAlmostEqual(g.retry_after(), model.retry_after(t),
                                     places=9)
                admitted += got
            tc.assertLessEqual(admitted,
                               burst + rate * max(0.0, max_t - start) + 1)
        elif mode == 8:  # skew: backwards grants nothing, resume exact
            start = rng.choice([-100.0, 1000.0])
            clock = FakeClock(start)
            g = GCRALimiter(rate, burst, clock=clock)
            for _ in range(burst):
                tc.assertTrue(g.allow())
            for backwards in [start - 1, -10_000.0, start - interval / 2]:
                clock.t = backwards
                tc.assertFalse(g.allow())
                tc.assertLessEqual(g.retry_after(), interval + 1e-9)
            clock.t = start
            tc.assertFalse(g.allow())
            clock.t = start + interval
            tc.assertTrue(g.allow())
        else:  # independence; retry_after never consumes
            c1, c2 = FakeClock(), FakeClock()
            g1 = GCRALimiter(rate, burst, clock=c1)
            g2 = GCRALimiter(rate, burst + 2, clock=c2)
            for _ in range(5):
                tc.assertEqual(g2.retry_after(), 0.0)
            for _ in range(burst):
                tc.assertTrue(g1.allow())
            tc.assertFalse(g1.allow())
            tc.assertEqual([g2.allow() for _ in range(burst + 3)],
                           [True] * (burst + 2) + [False])
    return run


# ----------------------------------------------------------- sliding window
def sliding_case(i):
    def run(tc):
        rng = rng_for(3, i)
        mode = i % 10
        limit = rng.randint(1, 50)
        window = rng.choice([0.25, 0.5, 1.0, 10.0, 60.0, 300.0])
        base = math.floor(1000.0 / window) * window
        if mode == 0:  # exact limit inside one window, any offset
            offset = rng.choice([0, 0.25, 0.5, 0.75]) * window
            clock = FakeClock(base + offset)
            s = SlidingWindowCounter(limit, window, clock=clock)
            tc.assertEqual(s.estimate(), 0.0)
            tc.assertEqual([s.allow() for _ in range(limit + 3)],
                           [True] * limit + [False] * 3)
            tc.assertAlmostEqual(s.estimate(), float(limit), places=9)
        elif mode == 1:  # no boundary double-burst; halfway formula
            clock = FakeClock(base + window * 0.75)
            s = SlidingWindowCounter(limit, window, clock=clock)
            for _ in range(limit):
                tc.assertTrue(s.allow())
            clock.t = base + window  # prev weighted ~full: still shut
            tc.assertFalse(s.allow())
            frac = rng.choice([0.25, 0.5, 0.75])
            clock.t = base + window * (1 + frac)
            admitted = sum(s.allow() for _ in range(limit + 2))
            # Admit while limit*(1-frac)+k < limit  =>  k = ceil(limit*frac)
            tc.assertEqual(admitted, math.ceil(limit * frac))
            tc.assertGreaterEqual(s.estimate(), limit - 1e-9)
            tc.assertLess(s.estimate(), limit + 1)
        elif mode == 2:  # estimate decays linearly, monotonically
            clock = FakeClock(base)
            s = SlidingWindowCounter(limit, window, clock=clock)
            filled = rng.randint(1, limit)
            for _ in range(filled):
                tc.assertTrue(s.allow())
            estimates = []
            for frac in [0, 0.25, 0.5, 0.75, 1.0]:
                clock.t = base + window * (1 + frac)
                estimates.append(s.estimate())
                tc.assertAlmostEqual(estimates[-1], filled * (1 - frac),
                                     places=9)
            tc.assertEqual(estimates, sorted(estimates, reverse=True))
        elif mode == 3:  # >=2 windows idle: history forgotten
            clock = FakeClock(base)
            s = SlidingWindowCounter(limit, window, clock=clock)
            for _ in range(limit):
                s.allow()
            clock.t = base + window * rng.choice([2, 2.5, 3, 10, 100])
            tc.assertEqual(s.estimate(), 0.0)
            tc.assertEqual([s.allow() for _ in range(limit + 1)],
                           [True] * limit + [False])
        elif mode == 4:  # backwards skew: estimate frozen at max seen
            clock = FakeClock(base)
            s = SlidingWindowCounter(limit, window, clock=clock)
            for _ in range(limit):
                s.allow()
            clock.t = base + window * 1.5  # estimate limit/2, room again
            admitted = sum(s.allow() for _ in range(limit))
            tc.assertEqual(admitted, math.ceil(limit / 2))
            frozen = s.estimate()
            tc.assertFalse(s.allow())
            for backwards in [base, base - 10 * window, base + window]:
                clock.t = backwards
                # No inflation from prev+curr, no reset: same estimate,
                # same (rejecting) decision as at the max time seen.
                tc.assertAlmostEqual(s.estimate(), frozen, places=9)
                tc.assertFalse(s.allow())
            clock.t = base + window * 2.5  # beyond max: decay resumes
            tc.assertLess(s.estimate(), frozen)
        elif mode == 5:  # random trace incl. skew vs reference model
            clock = FakeClock(base)
            s = SlidingWindowCounter(limit, window, clock=clock)
            model = SlidingModel(limit, window, base)
            t = base
            for _ in range(rng.randint(10, 80)):
                t += rng.choice([0, window / 4, window / 2, window,
                                 2 * window, -window / 2, -3 * window])
                clock.t = t
                tc.assertEqual(s.allow(), model.allow(t), f"t={t}")
                tc.assertAlmostEqual(s.estimate(), model.estimate(t),
                                     places=9)
                tc.assertGreaterEqual(s.estimate(), 0.0)
                tc.assertLess(s.estimate(), limit + 1)
        elif mode == 6:  # invalid arguments; integral-float limit ok
            bad = rng.choice([
                (0, window), (-1, window), (1.5, window), (True, window),
                (float("nan"), window), (float("inf"), window),
                ("5", window),
                (limit, 0), (limit, -1), (limit, float("nan")),
                (limit, float("inf")), (limit, True), (limit, "60"),
                (limit, None),
            ])
            with tc.assertRaises(ValueError):
                SlidingWindowCounter(bad[0], bad[1], clock=FakeClock(base))
            s = SlidingWindowCounter(float(limit), window,
                                     clock=FakeClock(base))
            tc.assertEqual([s.allow() for _ in range(limit + 1)],
                           [True] * limit + [False])
        elif mode == 7:  # estimate bound + curr never exceeds limit
            clock = FakeClock(base)
            s = SlidingWindowCounter(limit, window, clock=clock)
            t = base
            for _ in range(rng.randint(20, 120)):
                t += rng.choice([0, window / 8, window / 4, window / 2])
                clock.t = t
                s.allow()
                tc.assertGreaterEqual(s.estimate(), 0.0)
                tc.assertLess(s.estimate(), limit + 1)
        elif mode == 8:  # decimal windows: boundary still shut
            dec_window = rng.choice([0.1, 0.2, 0.3, 0.7, 1.1, 2.3, 60.0])
            start = math.floor(1000.0 / dec_window) * dec_window
            clock = FakeClock(start + dec_window * 0.5)
            s = SlidingWindowCounter(limit, dec_window, clock=clock)
            for _ in range(limit):
                tc.assertTrue(s.allow())
            clock.t = start + dec_window
            tc.assertFalse(s.allow())  # no double-burst at boundary
            tc.assertAlmostEqual(s.estimate(), float(limit), delta=0.01)
            clock.t = start + dec_window * 3
            tc.assertTrue(s.allow())
        else:  # independence; estimate() never consumes
            c1, c2 = FakeClock(base), FakeClock(base)
            s1 = SlidingWindowCounter(limit, window, clock=c1)
            s2 = SlidingWindowCounter(limit + 3, window, clock=c2)
            for _ in range(limit):
                tc.assertTrue(s1.allow())
            tc.assertFalse(s1.allow())
            for _ in range(5):
                tc.assertEqual(s2.estimate(), 0.0)
            tc.assertEqual([s2.allow() for _ in range(limit + 4)],
                           [True] * (limit + 3) + [False])
    return run


# ------------------------------------------------------------------- leased
def _leased_invariants(tc, store, nodes, burst, chunk):
    admitted = sum(n.admitted for n in nodes)
    stranded = sum(n.stranded for n in nodes)
    tc.assertEqual(admitted + stranded, store.granted_total)
    tc.assertLessEqual(store.granted_total, burst)
    tc.assertLessEqual(admitted, burst)
    # A node leases only when empty and consumes 1 immediately.
    tc.assertLessEqual(stranded, len(nodes) * max(0, chunk - 1))
    return admitted, stranded


def leased_case(i):
    def run(tc):
        rng = rng_for(4, i)
        mode = i % 10
        if mode == 0:  # frozen budget, round-robin: never over-admit
            nodes_n = rng.randint(1, 20)
            chunk = rng.choice([1, 5, 10, 50, 100])
            burst = rng.randint(10, 2000)
            clock = FakeClock()
            store = CentralLeaseStore(0.001, burst, clock=clock)
            nodes = [LeasedNodeLimiter(store, chunk)
                     for _ in range(nodes_n)]
            demand = burst + nodes_n * chunk + rng.randint(0, 200)
            for step in range(demand):
                nodes[step % nodes_n].allow()
            admitted, _ = _leased_invariants(tc, store, nodes, burst, chunk)
            tc.assertGreaterEqual(admitted, burst - nodes_n * chunk)
            tc.assertEqual(admitted + sum(n.rejected for n in nodes), demand)
        elif mode == 1:  # refill cycles admit exactly the refilled amount
            rate = rng.choice([10.0, 100.0, 1000.0])
            burst = int(rate)
            clock = FakeClock()
            store = CentralLeaseStore(rate, burst, clock=clock)
            node = LeasedNodeLimiter(store, chunk=max(1, burst // 2))
            tc.assertEqual(sum(node.allow() for _ in range(burst * 2)), burst)
            for _cycle in range(rng.randint(1, 3)):
                clock.advance(1.0)  # +rate tokens, capped at burst
                tc.assertEqual(
                    sum(node.allow() for _ in range(burst * 2)), burst)
            tc.assertLessEqual(store.granted_total,
                               burst + rate * (clock.t - 1000.0))
        elif mode == 2:  # lease(): partial, zero, call/grant accounting
            burst = rng.randint(1, 500)
            clock = FakeClock()
            store = CentralLeaseStore(0.001, burst, clock=clock)
            total, calls = 0, 0
            for _ in range(rng.randint(2, 10)):
                chunk = rng.randint(1, 300)
                grant = store.lease(chunk)
                calls += 1
                tc.assertIsInstance(grant, int)
                tc.assertGreaterEqual(grant, 0)
                tc.assertLessEqual(grant, chunk)
                total += grant
                tc.assertEqual(total, store.granted_total)
                tc.assertEqual(calls, store.lease_calls)
            tc.assertLessEqual(total, burst)
            tc.assertEqual(store.lease(burst * 2), burst - total)
            tc.assertEqual(store.lease(10), 0)  # exhausted: grants 0
            tc.assertEqual(store.granted_total, burst)
        elif mode == 3:  # invalid args; integral floats accepted
            clock = FakeClock()
            store = CentralLeaseStore(1, 100, clock=clock)
            with tc.assertRaises(ValueError):
                store.lease(rng.choice([0, -1, 2.5, True, "10", None,
                                        float("nan"), float("inf")]))
            with tc.assertRaises(ValueError):
                LeasedNodeLimiter(store, chunk=rng.choice(
                    [0, -5, 1.5, True, "10", None]))
            with tc.assertRaises(ValueError):
                CentralLeaseStore(rng.choice([0, -1, True, "1"]), 100,
                                  clock=clock)
            with tc.assertRaises(ValueError):
                simulate_distributed(
                    nodes=rng.choice([0, -1, 1.5, True]),
                    requests_per_node=1, rate_per_sec=1, burst=10,
                    chunk=1, clock=clock)
            with tc.assertRaises(ValueError):
                simulate_distributed(
                    nodes=1, requests_per_node=rng.choice([-1, 0.5, True]),
                    rate_per_sec=1, burst=10, chunk=1, clock=clock)
            # Integral floats are valid everywhere the validators allow
            # them -- including simulate_distributed's counts.
            tc.assertEqual(store.lease(10.0), 10)
            node = LeasedNodeLimiter(store, chunk=5.0)
            tc.assertTrue(node.allow())
            r = simulate_distributed(nodes=2.0, requests_per_node=3.0,
                                     rate_per_sec=1, burst=100, chunk=2.0,
                                     clock=FakeClock())
            tc.assertEqual(r.admitted, 6)
            tc.assertEqual(r.admitted + r.rejected, 6)
        elif mode == 4:  # threaded simulation invariants, frozen budget
            nodes_n = rng.randint(2, 8)
            chunk = rng.choice([1, 5, 10, 25])
            burst = rng.randint(50, 2000)
            per_node = rng.randint(50, 400)
            r = simulate_distributed(
                nodes=nodes_n, requests_per_node=per_node,
                rate_per_sec=0.001, burst=burst, chunk=chunk,
                clock=FakeClock())
            tc.assertLessEqual(r.admitted, burst)
            tc.assertLessEqual(r.granted, burst)
            tc.assertEqual(r.admitted + r.stranded, r.granted)
            tc.assertLessEqual(r.stranded, nodes_n * max(0, chunk - 1))
            tc.assertEqual(r.admitted + r.rejected, nodes_n * per_node)
            if nodes_n * per_node >= burst + nodes_n * chunk:
                tc.assertGreaterEqual(r.admitted, burst - nodes_n * chunk)
        elif mode == 5:  # central calls ~ admissions/chunk, not per request
            nodes_n = rng.randint(1, 10)
            chunk = rng.choice([10, 50, 100, 250])
            per_node = chunk * rng.randint(1, 8)
            r = simulate_distributed(
                nodes=nodes_n, requests_per_node=per_node,
                rate_per_sec=1, burst=10 ** 9, chunk=chunk,
                clock=FakeClock())
            tc.assertEqual(r.admitted, nodes_n * per_node)
            tc.assertEqual(r.rejected, 0)
            tc.assertEqual(r.stranded, 0)  # demand is a chunk multiple
            tc.assertEqual(r.lease_calls, r.admitted // chunk)
            tc.assertLess(r.lease_calls, r.admitted)  # chunk > 1 here
        elif mode == 6:  # chunk=1: node == central bucket, lease per try
            rate, burst = rng.choice(RATES), rng.randint(1, 32)
            clock = FakeClock()
            store = CentralLeaseStore(rate, burst, clock=clock)
            node = LeasedNodeLimiter(store, chunk=1)
            model = BucketModel(rate, burst, clock.t)
            t, attempts = clock.t, 0
            for _ in range(rng.randint(10, 60)):
                t += rng.choice([0, 0.5 / rate, 1.0 / rate, 2.0 / rate])
                clock.t = t
                attempts += 1
                tc.assertEqual(node.allow(), model.allow(t), f"t={t}")
                tc.assertEqual(node.stranded, 0)
            tc.assertEqual(store.lease_calls, attempts)
            tc.assertEqual(node.admitted + node.rejected, attempts)
        elif mode == 7:  # chunk > burst / chunk > demand: stranded exact
            burst = rng.randint(1, 200)
            chunk = burst + rng.randint(1, 500)
            clock = FakeClock()
            store = CentralLeaseStore(0.001, burst, clock=clock)
            node = LeasedNodeLimiter(store, chunk=chunk)
            demand = rng.randint(1, burst + 50)
            admitted = sum(node.allow() for _ in range(demand))
            tc.assertEqual(admitted, min(demand, burst))
            tc.assertEqual(store.granted_total, burst)  # one big lease
            tc.assertEqual(node.stranded, burst - admitted)
            tc.assertEqual(store.lease_calls,
                           1 + max(0, demand - burst))
        elif mode == 8:  # random interleaving + time/skew: invariants
            nodes_n = rng.randint(1, 8)
            chunk = rng.choice([1, 3, 10, 40])
            rate = rng.choice([1.0, 10.0, 100.0])
            burst = rng.randint(20, 500)
            clock = FakeClock()
            store = CentralLeaseStore(rate, burst, clock=clock)
            nodes = [LeasedNodeLimiter(store, chunk)
                     for _ in range(nodes_n)]
            max_t, attempts = clock.t, 0
            for _ in range(rng.randint(20, 150)):
                clock.t += rng.choice([0, 0.1, 0.5, 1, -5])
                max_t = max(max_t, clock.t)
                attempts += 1
                rng.choice(nodes).allow()
                admitted = sum(n.admitted for n in nodes)
                stranded = sum(n.stranded for n in nodes)
                tc.assertEqual(admitted + stranded, store.granted_total)
                tc.assertLessEqual(stranded, nodes_n * max(0, chunk - 1))
                # Granted never exceeds the global token-bucket bound.
                tc.assertLessEqual(
                    store.granted_total,
                    burst + rate * (max_t - 1000.0) + 1e-6)
            tc.assertEqual(sum(n.admitted + n.rejected for n in nodes),
                           attempts)
        else:  # hot node starves quiet node; leases persist (no expiry)
            burst = rng.randint(50, 500)
            chunk = rng.choice([10, 25, 50])
            clock = FakeClock()
            store = CentralLeaseStore(1.0, burst, clock=clock)
            hot = LeasedNodeLimiter(store, chunk=chunk)
            quiet = LeasedNodeLimiter(store, chunk=chunk)
            tc.assertTrue(quiet.allow())  # quiet leases first, strands rest
            calls_after_quiet = store.lease_calls
            stranded_quiet = quiet.stranded
            hot_admitted = sum(hot.allow() for _ in range(burst * 2))
            tc.assertLessEqual(hot_admitted + 1, burst)
            tc.assertEqual(hot_admitted + 1 + hot.stranded
                           + stranded_quiet, store.granted_total)
            # Stranded lease is still usable much later, with no new
            # central call while the local balance lasts.
            clock.advance(100_000)
            calls_before = store.lease_calls
            for _ in range(stranded_quiet):
                tc.assertTrue(quiet.allow())
            tc.assertEqual(store.lease_calls, calls_before)
            tc.assertGreaterEqual(calls_before, calls_after_quiet)
    return run


# -------------------------------------------------------------- concurrency
def concurrency_case(i):
    def run(tc):
        rng = rng_for(5, i)
        mode = i % 5
        n = rng.randint(4, 8)
        barrier = threading.Barrier(n)
        results, lock = [], threading.Lock()

        def collect(value):
            with lock:
                results.append(value)

        if mode == 0:  # token bucket: exactly burst admitted under race
            burst = rng.randint(5, 100)
            per_thread = rng.randint(5, 30)
            bucket = TokenBucket(0.001, burst, clock=FakeClock())

            def race(_j):
                barrier.wait()
                collect(sum(bucket.allow() for _ in range(per_thread)))
        elif mode == 1:  # GCRA: exactly burst admitted under race
            burst = rng.randint(5, 100)
            per_thread = rng.randint(5, 30)
            gcra = GCRALimiter(0.001, burst, clock=FakeClock())

            def race(_j):
                barrier.wait()
                collect(sum(gcra.allow() for _ in range(per_thread)))
        elif mode == 2:  # sliding window: exactly limit admitted
            burst = rng.randint(5, 100)
            per_thread = rng.randint(5, 30)
            sliding = SlidingWindowCounter(burst, 60, clock=FakeClock(0))

            def race(_j):
                barrier.wait()
                collect(sum(sliding.allow() for _ in range(per_thread)))
        elif mode == 3:  # central leases: grants sum exactly, never over
            burst = rng.randint(10, 500)
            chunk = rng.choice([5, 10, 25, 100])
            per_thread = 1
            store = CentralLeaseStore(0.001, burst, clock=FakeClock())

            def race(_j):
                barrier.wait()
                collect(store.lease(chunk))
        else:  # leased nodes racing on one store: invariants hold
            burst = rng.randint(50, 1000)
            chunk = rng.choice([5, 10, 25])
            per_thread = rng.randint(20, 100)
            store = CentralLeaseStore(0.001, burst, clock=FakeClock())
            nodes = [LeasedNodeLimiter(store, chunk) for _ in range(n)]

            def race(j):
                barrier.wait()
                collect(sum(nodes[j].allow() for _ in range(per_thread)))

        threads = [threading.Thread(target=race, args=(j,))
                   for j in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        tc.assertFalse(any(t.is_alive() for t in threads), "thread hung")
        tc.assertEqual(len(results), n)
        if mode in (0, 1, 2):
            tc.assertEqual(sum(results), min(burst, n * per_thread))
        elif mode == 3:
            tc.assertEqual(sum(results), min(burst, n * chunk))
            tc.assertEqual(sum(results), store.granted_total)
            tc.assertEqual(store.lease_calls, n)
        else:
            admitted, _ = _leased_invariants(tc, store, nodes, burst, chunk)
            tc.assertEqual(admitted, sum(results))
            tc.assertEqual(
                admitted + sum(node.rejected for node in nodes),
                n * per_thread)
    return run


_GENERATORS = {
    "token_bucket": token_bucket_case,
    "gcra": gcra_case,
    "sliding": sliding_case,
    "leased": leased_case,
    "concurrency": concurrency_case,
}


class TestOption3Fuzz10k(unittest.TestCase):
    """10,800 generated cases, registered below as individual methods."""


def _register():
    for category, count in CASE_COUNTS.items():
        generator = _GENERATORS[category]
        for idx in range(count):
            case_fn = generator(idx)

            def make_test(fn):
                def test(self):
                    fn(self)
                return test

            setattr(TestOption3Fuzz10k, f"test_{category}_{idx:05d}",
                    make_test(case_fn))


_register()


class TestCaseCountIsHonest(unittest.TestCase):
    def test_registered_methods_match_declared_counts(self):
        methods = [name for name in dir(TestOption3Fuzz10k)
                   if name.startswith("test_")]
        self.assertEqual(len(methods), TOTAL_GENERATED)
        self.assertGreater(TOTAL_GENERATED, 10_000)
        for category, count in CASE_COUNTS.items():
            actual = sum(1 for m in methods
                         if m.startswith(f"test_{category}_"))
            self.assertEqual(actual, count, category)


if __name__ == "__main__":
    unittest.main()
