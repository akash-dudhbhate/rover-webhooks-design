"""Proven rate-limiter logic for Rover Option 3: 100M requests/minute.

Stdlib only. Implements, with injectable clocks for deterministic tests:

- TokenBucket            classic burst-tolerant limiter (lazy refill, O(1))
- GCRALimiter            Generic Cell Rate Algorithm: same semantics as a
                         token bucket, one timestamp of state per key
- SlidingWindowCounter   weighted previous-window estimate, O(1) memory
- CentralLeaseStore + LeasedNodeLimiter
                         distributed design: a central atomic store (the
                         role Redis + a Lua script plays in production)
                         leases chunks of tokens to N edge nodes; nodes
                         admit locally with zero network hops until their
                         lease runs out.

Bounded-error property of leasing (proved in OPTION3-rate-limiter.md and
exercised by the tests): the central store never grants more tokens than
the global token bucket allows, and a node never admits more than it was
granted, so total admissions NEVER exceed the global limit. The only
error is under-admission: at most N * chunk tokens can be stranded
(leased but unused) at any instant.
"""

from __future__ import annotations

import math
import threading
import time
from dataclasses import dataclass


def _finite_number(value) -> bool:
    """True for a real, finite int/float -- bool/str/None are not numbers
    here, matching the integral-argument validators below."""
    return isinstance(value, (int, float)) \
        and not isinstance(value, bool) and math.isfinite(value)


# ---------------------------------------------------------------- token bucket
class TokenBucket:
    """Lazy-refill token bucket. allow() is O(1) time, O(1) memory."""

    def __init__(self, rate_per_sec: float, burst: float, clock=time.monotonic):
        if not _finite_number(rate_per_sec) or not _finite_number(burst) \
                or rate_per_sec <= 0 or burst < 1:
            raise ValueError("rate must be > 0 and burst >= 1 (finite)")
        self.rate = float(rate_per_sec)
        self.burst = float(burst)
        self._clock = clock
        self._tokens = float(burst)
        self._last = clock()
        self._lock = threading.Lock()

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self._last)  # clock going backwards: no refill
        self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
        self._last = max(self._last, now)  # never move backwards

    def allow(self, cost: float = 1.0) -> bool:
        """Return True and consume one token if available. O(1)."""
        if not _finite_number(cost) or cost <= 0 or cost > self.burst:
            raise ValueError("cost must be positive, finite and <= burst")
        with self._lock:
            self._refill(self._clock())
            if self._tokens >= cost - 1e-9:  # float epsilon at exact refill
                self._tokens = max(0.0, self._tokens - cost)
                return True
            return False

    def retry_after(self, cost: float = 1.0) -> float:
        """Seconds until `cost` tokens will be available (0 if already)."""
        if not _finite_number(cost) or cost <= 0 or cost > self.burst:
            raise ValueError("cost must be positive, finite and <= burst")
        with self._lock:
            self._refill(self._clock())
            deficit = cost - self._tokens
            return 0.0 if deficit <= 0 else deficit / self.rate

    @property
    def tokens(self) -> float:
        """Current token balance after lazy refill."""
        with self._lock:
            self._refill(self._clock())
            return self._tokens


# ----------------------------------------------------------------------- GCRA
class GCRALimiter:
    """Generic Cell Rate Algorithm.

    Equivalent to a token bucket with rate R and burst B, but state is a
    single timestamp (theoretical arrival time, TAT) per key:
      emission interval  T   = 1 / R
      burst tolerance    tau = (B - 1) * T
    A request at time t is admitted iff t >= TAT - tau; on admission
    TAT = max(TAT, t) + T.  O(1) time and 8 bytes of state per key,
    which is why GCRA is popular for millions of keys.
    """

    def __init__(self, rate_per_sec: float, burst: int, clock=time.monotonic):
        if not _finite_number(rate_per_sec) or rate_per_sec <= 0 \
                or isinstance(burst, bool) \
                or not isinstance(burst, (int, float)) \
                or not math.isfinite(burst) or int(burst) != burst or burst < 1:
            raise ValueError("rate must be > 0 and burst >= 1 (finite)")
        self.rate = float(rate_per_sec)
        self.burst = int(burst)
        self._t = 1.0 / self.rate
        self._tau = (self.burst - 1) * self._t
        self._clock = clock
        self._tat: float | None = None
        self._last_seen = float("-inf")  # clocks may start negative
        self._lock = threading.Lock()

    def allow(self) -> bool:
        """Return True and consume one token if available. O(1)."""
        with self._lock:
            now = max(self._clock(), self._last_seen)  # skew clamp
            self._last_seen = now
            if self._tat is None or now + 1e-9 >= self._tat - self._tau:
                self._tat = max(self._tat if self._tat is not None else now,
                            now) + self._t  # TAT may be exactly 0.0
                return True
            return False

    def retry_after(self) -> float:
        """Seconds until the next request would be admitted."""
        with self._lock:
            if self._tat is None:
                return 0.0
            return max(0.0, (self._tat - self._tau)
                       - max(self._clock(), self._last_seen))


# ----------------------------------------------------------- sliding window ctr
class SlidingWindowCounter:
    """Weighted sliding-window counter (Cloudflare-style approximation).

    estimate = prev_count * (fraction of prev window still overlapping)
             + curr_count
    O(1) memory per key (two counters), no boundary double-burst like a
    fixed window, small bounded estimation error vs. an exact sliding log.
    """

    def __init__(self, limit: int, window_sec: float, clock=time.monotonic):
        if isinstance(limit, bool) or not isinstance(limit, (int, float)) \
                or not math.isfinite(limit) or int(limit) != limit or limit < 1 \
                or not _finite_number(window_sec) or window_sec <= 0:
            raise ValueError("limit >= 1 and finite window > 0 required")
        self.limit = int(limit)
        self.window = float(window_sec)
        self._clock = clock
        now = clock()
        self._window_start = math.floor(now / self.window) * self.window
        self._last_seen = now  # skew clamp: time never moves backwards
        self._curr = 0
        self._prev = 0
        self._lock = threading.Lock()

    def _roll(self, now: float) -> None:
        start = math.floor(now / self.window) * self.window
        if start <= self._window_start:
            return  # same window, or clock stepped backwards: ignore
        # Exactly one window later: curr becomes prev; older: both reset.
        # Both starts are window multiples, so round the ratio: a raw
        # `diff <= window` misfires on float error for decimal windows
        # at large clock values (e.g. window=2.3 near t=1000).
        windows_later = round((start - self._window_start) / self.window)
        self._prev = self._curr if windows_later == 1 else 0
        self._curr = 0
        self._window_start = start

    def estimate(self) -> float:
        """Current weighted sliding-window estimate. O(1)."""
        with self._lock:
            now = max(self._clock(), self._last_seen)
            self._last_seen = now
            self._roll(now)
            elapsed_frac = min(1.0, max(0.0,
                (now - self._window_start) / self.window))
            return self._prev * (1.0 - elapsed_frac) + self._curr

    def allow(self) -> bool:
        """Return True and consume one token if available. O(1)."""
        with self._lock:
            now = max(self._clock(), self._last_seen)
            self._last_seen = now
            self._roll(now)
            elapsed_frac = min(1.0, max(0.0,
                (now - self._window_start) / self.window))
            est = self._prev * (1.0 - elapsed_frac) + self._curr
            if est < self.limit:
                self._curr += 1
                return True
            return False


# ------------------------------------------------- distributed leased buckets
class CentralLeaseStore:
    """Atomic central token source — the role of Redis + Lua in production.

    In production one Lua script does refill-check-decrement atomically on
    a single Redis key (single-threaded script execution = no race). Here
    a lock gives the same atomicity semantics for the simulation.

    Invariant: total tokens ever granted up to time t
               <= burst + rate * (t - t0).      (token-bucket bound)
    """

    def __init__(self, rate_per_sec: float, burst: float, clock=time.monotonic):
        self._bucket = TokenBucket(rate_per_sec, burst, clock=clock)
        self.granted_total = 0
        self.lease_calls = 0
        self._lock = threading.Lock()

    def lease(self, chunk: int) -> int:
        """Grant up to `chunk` tokens atomically; may grant fewer, or 0."""
        if isinstance(chunk, bool) or not isinstance(chunk, (int, float)) \
                or not math.isfinite(chunk) or int(chunk) != chunk or chunk < 1:
            raise ValueError("chunk must be a positive integer")
        chunk = int(chunk)
        # TokenBucket.allow is atomic under its lock; grant the largest
        # affordable amount by trying chunk, then what is available.
        # (In Redis/Lua this is one script; here we loop under the same
        #  bucket lock semantics via allow() calls — grant is still never
        #  above the bucket balance, so the invariant holds.)
        with self._lock:  # read-balance + debit as one atomic step
            self.lease_calls += 1
            available = int(self._bucket.tokens)
            grant = min(chunk, available)
            if grant > 0 and self._bucket.allow(grant):
                self.granted_total += grant
                return grant
            return 0


class LeasedNodeLimiter:
    """One edge node: admits from its local lease, refills by leasing.

    Hot path is a local integer decrement — no network, no lock contention
    across nodes. Central calls happen once per `chunk` admissions, so
    central load = admissions / chunk.
    """

    def __init__(self, store: CentralLeaseStore, chunk: int):
        if isinstance(chunk, bool) or not isinstance(chunk, (int, float)) \
                or not math.isfinite(chunk) or int(chunk) != chunk or chunk < 1:
            raise ValueError("chunk must be a positive integer")
        self._store = store
        self._chunk = int(chunk)
        self._balance = 0
        self.admitted = 0
        self.rejected = 0
        self._lock = threading.Lock()

    def allow(self) -> bool:
        """Return True and consume one token if available. O(1)."""
        with self._lock:
            if self._balance == 0:
                self._balance = self._store.lease(self._chunk)
            if self._balance > 0:
                self._balance -= 1
                self.admitted += 1
                return True
            self.rejected += 1
            return False

    @property
    def stranded(self) -> int:
        """Leased-but-unused tokens held by this node right now."""
        with self._lock:
            return self._balance


@dataclass
class SimulationResult:
    admitted: int
    rejected: int
    granted: int
    lease_calls: int
    stranded: int


def simulate_distributed(
    nodes: int,
    requests_per_node: int,
    rate_per_sec: float,
    burst: float,
    chunk: int,
    clock=time.monotonic,
) -> SimulationResult:
    """Fire requests_per_node at each of `nodes` leased limiters (threads)."""
    if isinstance(nodes, bool) or not isinstance(nodes, (int, float)) \
            or not math.isfinite(nodes) or int(nodes) != nodes or nodes < 1 \
            or isinstance(requests_per_node, bool) \
            or not isinstance(requests_per_node, (int, float)) \
            or not math.isfinite(requests_per_node) \
            or int(requests_per_node) != requests_per_node \
            or requests_per_node < 0:
        raise ValueError("nodes >= 1 and requests_per_node >= 0 (integers)")
    nodes, requests_per_node = int(nodes), int(requests_per_node)
    store = CentralLeaseStore(rate_per_sec, burst, clock=clock)
    limiters = [LeasedNodeLimiter(store, chunk) for _ in range(nodes)]

    def hammer(lim: LeasedNodeLimiter) -> None:
        for _ in range(requests_per_node):
            lim.allow()

    threads = [threading.Thread(target=hammer, args=(l,)) for l in limiters]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return SimulationResult(
        admitted=sum(l.admitted for l in limiters),
        rejected=sum(l.rejected for l in limiters),
        granted=store.granted_total,
        lease_calls=store.lease_calls,
        stranded=sum(l.stranded for l in limiters),
    )
