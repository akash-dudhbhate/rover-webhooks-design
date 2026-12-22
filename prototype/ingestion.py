"""Prototype: idempotent webhook ingestion (stdlib only).

Demonstrates the core logic from DESIGN.md:
- HMAC-SHA256 signature verification with timestamp tolerance (replay defence)
- Tiered deduplication: Bloom filter (fast "definitely new") + exact store
- Ack only after durable log append; duplicates acked as `duplicate`
- Per-sender token-bucket rate limiting
- Downstream processing with bounded retries + exponential backoff -> DLQ

This is a single-process teaching prototype, not production code:
the "durable log" is an in-memory list standing in for Kafka/Redpanda.
"""
from __future__ import annotations

import hashlib
import hmac
import math
import threading
import time
from dataclasses import dataclass, field


# ---------------------------------------------------------------- HMAC ----
def sign(secret: bytes, timestamp: int, body: bytes) -> str:
    """Return hex HMAC-SHA256 over "timestamp.body"."""
    msg = f"{timestamp}.".encode() + body
    return hmac.new(secret, msg, hashlib.sha256).hexdigest()


def verify_signature(secret: bytes, timestamp: int, body: bytes,
                     signature: str, now: float | None = None,
                     tolerance_s: int = 300) -> bool:
    """Constant-time compare + timestamp window blocks replay attacks."""
    now = time.time() if now is None else now
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)) \
            or not math.isfinite(timestamp):
        return False
    if not math.isfinite(now) or not math.isfinite(tolerance_s) \
            or tolerance_s < 0 or abs(now - timestamp) > tolerance_s:
        return False
    # Malformed signatures (bytes, non-ASCII, wrong type) are simply
    # invalid — never let attacker-controlled input raise here.
    if isinstance(signature, (bytes, bytearray)):
        try:
            signature = bytes(signature).decode("ascii")
        except UnicodeDecodeError:
            return False
    if not isinstance(signature, str) or not signature.isascii():
        return False
    expected = sign(secret, timestamp, body)
    return hmac.compare_digest(expected, signature)


# --------------------------------------------------------- Bloom filter ----
class BloomFilter:
    """Probabilistic set: no false negatives, tunable false positives.

    Sizing (standard formulas):
      m = -n * ln(p) / (ln 2)^2   bits
      k = (m / n) * ln 2          hash functions
    For n=10M keys, p=0.01 -> m ~= 95.9 Mbit ~= 12 MB, k ~= 7.
    Double hashing (Kirsch-Mitzenmacher) derives k positions from
    two base hashes: h_i = h1 + i*h2 (mod m).
    """

    def __init__(self, capacity: int, fp_rate: float = 0.01):
        if isinstance(capacity, bool) \
                or not isinstance(capacity, (int, float)) \
                or not math.isfinite(capacity) \
                or int(capacity) != capacity or capacity <= 0:
            raise ValueError("capacity must be a positive integer")
        capacity = int(capacity)
        if not math.isfinite(fp_rate) or not 0 < fp_rate < 1:
            raise ValueError("fp_rate must be between 0 and 1")
        self.m = max(8, int(-capacity * math.log(fp_rate) / (math.log(2) ** 2)))
        self.k = max(1, int(round((self.m / capacity) * math.log(2))))
        self.bits = bytearray((self.m + 7) // 8)
        self.count = 0

    def _positions(self, key: str):
        digest = hashlib.sha256(key.encode()).digest()
        h1 = int.from_bytes(digest[:8], "big")
        h2 = int.from_bytes(digest[8:16], "big") or 1
        for i in range(self.k):
            yield (h1 + i * h2) % self.m

    def add(self, key: str) -> None:
        """Insert key. O(k) bit sets; re-adding is idempotent."""
        for pos in self._positions(key):
            self.bits[pos // 8] |= 1 << (pos % 8)
        self.count += 1

    def __contains__(self, key: str) -> bool:
        """True if key may be present (never a false negative). O(k)."""
        return all(self.bits[p // 8] >> (p % 8) & 1 for p in self._positions(key))


# ------------------------------------------------------------- Dedupe ------
class DedupeStore:
    """Tier 1 Bloom (definitely-new fast path) + Tier 2 exact dict w/ TTL.

    Bloom says "absent"  -> definitely new, skip exact lookup.
    Bloom says "maybe"   -> exact store decides (kills false positives).
    """

    def __init__(self, capacity: int = 100_000, ttl_s: float = 7 * 24 * 3600):
        if not math.isfinite(ttl_s) or ttl_s <= 0:
            raise ValueError("ttl_s must be positive and finite")
        self.bloom = BloomFilter(capacity)
        self.exact: dict[str, float] = {}   # key -> expiry epoch
        self.ttl_s = ttl_s
        self.exact_lookups = 0
        self._lock = threading.Lock()

    @staticmethod
    def make_key(sender_id: str, idempotency_key: str) -> str:
        """Sender-scoped dedupe key.

        Length-prefixed, so no (sender, key) pair can collide with a
        different pair even if either contains NUL or ':' characters.
        """
        return f"{len(sender_id)}:{sender_id}\x00{idempotency_key}"

    def check_and_add(self, sender_id: str, idempotency_key: str,
                      now: float | None = None) -> bool:
        """Return True if duplicate (already seen, within TTL).

        Atomic under a lock: concurrent retries of one key serialise,
        so exactly one caller sees "new". Expiry is exclusive: at
        now == expiry the entry is already expired.
        """
        now = time.time() if now is None else now
        key = self.make_key(sender_id, idempotency_key)
        with self._lock:
            if key in self.bloom:
                self.exact_lookups += 1
                expiry = self.exact.get(key)
                if expiry is not None and expiry > now:
                    return True
                # Bloom false positive, or expired entry: treat as new.
            self.bloom.add(key)
            self.exact[key] = now + self.ttl_s
            return False


# --------------------------------------------------------- Rate limiter ----
class TokenBucket:
    """Per-sender fairness: refill `rate` tokens/s up to `burst`."""

    def __init__(self, rate: float, burst: float):
        if not math.isfinite(rate) or not math.isfinite(burst) \
                or rate < 0 or burst < 0:
            raise ValueError("rate and burst must be finite, non-negative")
        self.rate, self.burst = rate, burst
        self.tokens = burst
        self.updated: float | None = None
        self._lock = threading.Lock()

    def allow(self, now: float | None = None) -> bool:
        """Return True and consume one token if available. O(1)."""
        now = time.time() if now is None else now
        with self._lock:
            if self.updated is not None and now > self.updated:
                # Clock stepping backwards grants no refill and does
                # not move `updated` back (else returning to the old
                # time would mint free tokens).
                self.tokens = min(
                    self.burst,
                    self.tokens + (now - self.updated) * self.rate)
                self.updated = now
            elif self.updated is None:
                self.updated = now
            # 1e-6 epsilon: `now` here is epoch seconds (~1.8e9), where
            # float spacing makes an exact 1-token refill land at
            # 0.999999. The epsilon absorbs that without minting tokens
            # at any meaningful rate.
            if self.tokens >= 1.0 - 1e-6:
                self.tokens = max(0.0, self.tokens - 1.0)
                return True
            return False


# ------------------------------------------------------------- Service -----
@dataclass
class Event:
    ingest_id: int
    sender_id: str
    idempotency_key: str
    body: bytes
    received_at: float
    attempts: int = 0
    status: str = "accepted"          # accepted | processed | dlq
    last_error: str | None = None


@dataclass
class IngestionService:
    secrets: dict[str, bytes]
    dedupe: DedupeStore = field(default_factory=DedupeStore)
    log: list[Event] = field(default_factory=list)   # stands in for Kafka
    dlq: list[Event] = field(default_factory=list)
    buckets: dict[str, TokenBucket] = field(default_factory=dict)
    max_body: int = 1_000_000
    rate: float = 1000.0
    burst: float = 2000.0
    _next_id: int = 1
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _ids: dict[tuple[str, str], int] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        if isinstance(self.max_body, bool) \
                or not isinstance(self.max_body, (int, float)) \
                or not math.isfinite(self.max_body) \
                or int(self.max_body) != self.max_body or self.max_body < 1:
            raise ValueError("max_body must be a positive integer")
        if not math.isfinite(self.rate) or not math.isfinite(self.burst) \
                or self.rate < 0 or self.burst < 0:
            raise ValueError("rate and burst must be finite, non-negative")

    def accept(self, sender_id: str, idempotency_key: str, body: bytes,
               signature: str, timestamp: int,
               now: float | None = None) -> tuple[int, dict]:
        """Returns (http_status, payload). Ack only after durable append."""
        now = time.time() if now is None else now
        if not body or not idempotency_key or not sender_id:
            return 400, {"error": "empty body, sender or idempotency key"}
        if len(body) > self.max_body:
            return 413, {"error": "payload too large"}
        secret = self.secrets.get(sender_id)
        if secret is None or not verify_signature(
                secret, timestamp, body, signature, now=now):
            return 401, {"error": "invalid signature or stale timestamp"}
        # Serialise quota+dedupe+append so concurrent retries cannot
        # both pass dedupe or share an ingest_id. Production: the
        # partition key (sender_id) gives the same serialisation.
        with self._lock:
            bucket = self.buckets.setdefault(
                sender_id, TokenBucket(self.rate, self.burst))
            if not bucket.allow(now):
                return 429, {"error": "rate limited", "retry_after_s": 1}
            if self.dedupe.check_and_add(sender_id, idempotency_key, now=now):
                # Duplicate retry: event is already safely with us ->
                # 202 with the original ingest_id, so the sender stops
                # retrying. Not an error.
                return 202, {"status": "duplicate",
                             "ingest_id": self._ids.get(
                                 (sender_id, idempotency_key))}
            event = Event(self._next_id, sender_id, idempotency_key, body, now)
            self._next_id += 1
            self.log.append(event)    # durable write BEFORE ack
            self._ids[(sender_id, idempotency_key)] = event.ingest_id
            return 202, {"status": "accepted", "ingest_id": event.ingest_id}

    # ------------------------------------------------ downstream ---------
    @staticmethod
    def backoff_s(attempt: int, base: float = 1.0, cap: float = 300.0) -> float:
        """Exponential backoff: 1, 2, 4, 8, ... capped. (Add jitter in prod.)"""
        if isinstance(attempt, bool) \
                or not isinstance(attempt, (int, float)) \
                or not math.isfinite(attempt) \
                or int(attempt) != attempt or attempt < 0:
            raise ValueError("attempt must be a non-negative integer")
        if not math.isfinite(base) or not math.isfinite(cap) \
                or base <= 0 or cap <= 0:
            raise ValueError("base and cap must be positive and finite")
        # Cap before exponentiating: attempt=10_000 must not overflow.
        if int(attempt) >= 1024 or base * (2.0 ** min(int(attempt), 1023)) >= cap:
            return cap
        return base * (2 ** int(attempt))

    def process(self, handler, max_attempts: int = 5) -> dict:
        """Deliver each logged event at-least-once; poison -> DLQ.

        `handler(event)` must be idempotent on event.idempotency_key.
        Returns counts. Backoff delays are computed, not slept, so the
        prototype stays fast; production schedules redelivery.
        """
        if isinstance(max_attempts, bool) \
                or not isinstance(max_attempts, (int, float)) \
                or not math.isfinite(max_attempts) \
                or int(max_attempts) != max_attempts or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        stats = {"processed": 0, "dlq": 0}
        for event in self.log:
            if event.status != "accepted":
                continue
            while event.attempts < max_attempts:
                event.attempts += 1
                try:
                    handler(event)
                    event.status = "processed"
                    stats["processed"] += 1
                    break
                except Exception as exc:            # noqa: BLE001 - demo
                    event.last_error = str(exc)
                    _ = self.backoff_s(event.attempts - 1)
            else:
                event.status = "dlq"
                self.dlq.append(event)
                stats["dlq"] += 1
        return stats
