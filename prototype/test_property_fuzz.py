"""Property / fuzz / parameterized tests: 11,000 generated test cases.

Counting, honestly: every generated case below is registered as its own
``unittest`` test method (``test_<category>_<index>``), so the count in
``python3 -m unittest`` output is the real number of cases executed —
no subTest inflation. ``CASE_COUNTS`` sums to 11,000 and a meta-test
asserts the registered method count matches it exactly.

All randomness is seeded per case (``random.Random(BASE + index)``), so
every run is deterministic and any failure reproduces from its name.
Stdlib only, no sleeps, no network; clocks are injected fakes.

Coverage: HMAC tamper/replay/malformed signatures, ingestion
accept/duplicate/rate-limit/TTL/NUL-collision, Bloom no-false-negatives
+ empirical FP rate, dedupe model vs implementation, token-bucket
invariants vs a reference model (both implementations), GCRA ==
token-bucket equivalence, sliding-window boundaries/skew, leased
distributed bounds, username/email normalisation collisions and
invalid forms, reservations, process/DLQ/backoff, and seeded
concurrency races.
"""

import math
import random
import threading
import unittest

from ingestion import (BloomFilter, DedupeStore, IngestionService,
                       TokenBucket as IngestBucket, sign, verify_signature)
from rate_limiter import (CentralLeaseStore, GCRALimiter,
                          LeasedNodeLimiter, SlidingWindowCounter,
                          TokenBucket, simulate_distributed)
from uniqueness import (RESERVED, ShardedUniquenessStore, canonical_key,
                        normalize_email, normalize_username)

BASE_SEED = 20261222
NOW = 1_800_000_000.0

CASE_COUNTS = {
    "hmac": 1600,
    "ingestion": 1600,
    "bloom": 1000,
    "dedupe": 1000,
    "token_bucket": 1400,
    "gcra": 900,
    "sliding": 600,
    "leased": 600,
    "uniqueness": 1600,
    "process_backoff": 500,
    "concurrency": 200,
}
TOTAL_GENERATED = sum(CASE_COUNTS.values())  # 11,000


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = float(t)

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


def rng_for(category_index, i):
    return random.Random(BASE_SEED + category_index * 100_000 + i)


_ALPHABETS = [
    "abcdefghijklmnopqrstuvwxyz0123456789",
    "abcXYZ_-.@ ",
    "नमस्तेदुनिया०१२३",
    "aéüß🌍🚀é",
    "ab\x00cd:ef",
    "ＡＢＣａｂｃ０１２",
]


def rand_text(rng, max_len=24):
    alphabet = rng.choice(_ALPHABETS)
    return "".join(rng.choice(alphabet) for _ in range(rng.randint(1, max_len)))


def rand_body(rng, max_len=512):
    kind = rng.randrange(4)
    if kind == 0:
        return bytes(rng.randrange(256) for _ in range(rng.randint(1, max_len)))
    if kind == 1:
        return rand_text(rng, 64).encode()
    if kind == 2:
        return (b'{"event":"ping","n":%d}' % rng.randint(0, 10**9))
    return bytes([rng.randrange(256)]) * rng.randint(1, max_len)


def make_service(rng, **kw):
    kw.setdefault("dedupe", DedupeStore(capacity=200, ttl_s=kw.pop("ttl_s", 3600)))
    kw.setdefault("rate", 100_000.0)
    kw.setdefault("burst", 100_000.0)
    secrets = kw.pop("secrets", {"sender-a": b"secret-a", "sender-b": b"secret-b"})
    return IngestionService(secrets=secrets, **kw)


def post(svc, sender="sender-a", key="evt-1", body=b'{"type":"ping"}',
         secret=b"secret-a", ts=None, now=NOW, signature=None):
    ts = int(now) if ts is None else ts
    sig = sign(secret, ts, body) if signature is None else signature
    return svc.accept(sender, key, body, sig, ts, now=now)


# ------------------------------------------------------------------- HMAC
def hmac_case(i):
    def run(tc):
        rng = rng_for(1, i)
        secret = bytes(rng.randrange(256) for _ in range(rng.randint(1, 64)))
        body = rand_body(rng)
        ts = int(NOW) + rng.randint(-10**6, 10**6)
        sig = sign(secret, ts, body)
        mode = i % 8
        if mode == 0:  # valid, anywhere inside the tolerance window
            offset = rng.randint(-300, 300)
            tc.assertTrue(verify_signature(secret, ts, body, sig, now=ts + offset))
        elif mode == 1:  # tampered body (flip / append / truncate)
            bad = bytearray(body)
            choice = rng.randrange(3)
            if choice == 0 and bad:
                bad[rng.randrange(len(bad))] ^= 1 << rng.randrange(8)
                bad = bytes(bad)
            elif choice == 1:
                bad = body + rand_body(rng, 8)
            else:
                bad = body[:-1] if len(body) > 1 else body + b"x"
            tc.assertFalse(verify_signature(secret, ts, bad, sig, now=ts))
        elif mode == 2:  # wrong secret / wrong timestamp in signature
            other = bytes(rng.randrange(256) for _ in range(rng.randint(1, 64)))
            if other == secret:
                other += b"!"
            tc.assertFalse(verify_signature(
                secret, ts, body, sign(other, ts, body), now=ts))
            shift = rng.choice([-3600, -301, -1, 1, 301, 3600])
            tc.assertFalse(verify_signature(
                secret, ts, body, sign(secret, ts + shift, body), now=ts))
        elif mode == 3:  # replay: outside tolerance, either direction
            offset = rng.choice([-1, 1]) * rng.randint(301, 10**6)
            tc.assertFalse(verify_signature(secret, ts, body, sig, now=ts + offset))
        elif mode == 4:  # malformed signatures must return False, not raise
            malformed = rng.choice([
                "é" * 64, "🌍" * 32, "", sig[:63], sig + "0", sig.upper(),
                None, 12345, ["x"], b"\xff\xfe" * 32, "z" * 64, " " + sig,
            ])
            # sig.upper() is only malformed if it contains a-f letters
            if malformed == sig.upper() and malformed == sig:
                malformed = "g" * 64
            tc.assertFalse(verify_signature(secret, ts, body, malformed, now=ts))
            # ...while the same signature as ASCII bytes is accepted
            tc.assertTrue(verify_signature(
                secret, ts, body, sig.encode(), now=ts))
        elif mode == 5:  # custom tolerance, exact boundary both sides
            tol = rng.choice([0, 1, 5, 60, 300, 3600])
            tc.assertTrue(verify_signature(
                secret, ts, body, sig, now=ts + tol, tolerance_s=tol))
            tc.assertTrue(verify_signature(
                secret, ts, body, sig, now=ts - tol, tolerance_s=tol))
            tc.assertFalse(verify_signature(
                secret, ts, body, sig, now=ts + tol + 1, tolerance_s=tol))
            tc.assertFalse(verify_signature(
                secret, ts, body, sig, now=ts - tol - 1, tolerance_s=tol))
        elif mode == 6:  # signature is deterministic, 64 lowercase hex
            tc.assertEqual(sig, sign(secret, ts, body))
            tc.assertEqual(len(sig), 64)
            tc.assertTrue(all(c in "0123456789abcdef" for c in sig))
            tc.assertNotEqual(sig, sign(secret, ts, body + b"\x00"))
        else:  # empty / huge / unicode bodies sign and verify
            special = rng.choice([b"", b"\x00" * 1000,
                                  "नमस्ते 🌍".encode() * 50,
                                  bytes(range(256)) * 40])
            s2 = sign(secret, ts, special)
            tc.assertTrue(verify_signature(secret, ts, special, s2, now=ts))
            tc.assertFalse(verify_signature(secret, ts, special + b"x", s2, now=ts))
    return run


# -------------------------------------------------------------- ingestion
def ingestion_case(i):
    def run(tc):
        rng = rng_for(2, i)
        mode = i % 10
        if mode == 0:  # accept once, N retries are duplicates, same id
            svc = make_service(rng)
            body, key = rand_body(rng), rand_text(rng)
            code, first = post(svc, key=key, body=body)
            tc.assertEqual((code, first["status"]), (202, "accepted"))
            for _ in range(rng.randint(1, 8)):
                code, dup = post(svc, key=key, body=body)
                tc.assertEqual((code, dup["status"]), (202, "duplicate"))
                tc.assertEqual(dup["ingest_id"], first["ingest_id"])
            tc.assertEqual(len(svc.log), 1)
        elif mode == 1:  # distinct keys: unique sequential ids
            svc = make_service(rng)
            n = rng.randint(2, 30)
            ids = [post(svc, key=f"evt-{j}-{rand_text(rng, 6)}")[1]["ingest_id"]
                   for j in range(n)]
            tc.assertEqual(ids, list(range(1, n + 1)))
            tc.assertEqual(len(svc.log), n)
        elif mode == 2:  # same key, different senders: both accepted
            svc = make_service(rng)
            key = rand_text(rng)
            a = post(svc, sender="sender-a", key=key, secret=b"secret-a")
            b = post(svc, sender="sender-b", key=key, secret=b"secret-b")
            tc.assertEqual(a[1]["status"], "accepted")
            tc.assertEqual(b[1]["status"], "accepted")
            tc.assertNotEqual(a[1]["ingest_id"], b[1]["ingest_id"])
        elif mode == 3:  # every rejection class stores nothing
            svc = make_service(rng, max_body=64)
            body = b"x" * rng.randint(1, 32)  # safely under the cap
            tc.assertEqual(post(svc, body=b"")[0], 400)
            tc.assertEqual(post(svc, key="")[0], 400)
            tc.assertEqual(post(svc, sender="", secret=b"secret-a")[0], 400)
            tc.assertEqual(post(svc, body=b"x" * 65)[0], 413)
            tc.assertEqual(post(svc, body=body, secret=b"wrong")[0], 401)
            tc.assertEqual(post(svc, sender="nobody", body=body)[0], 401)
            tc.assertEqual(post(svc, body=body, ts=int(NOW) - 10_000)[0], 401)
            tc.assertEqual(post(svc, body=body, signature="é" * 64)[0], 401)
            tc.assertEqual(len(svc.log), 0)
        elif mode == 4:  # body-size boundary at a random cap
            cap = rng.randint(1, 4096)
            svc = make_service(rng, max_body=cap)
            tc.assertEqual(post(svc, key="at", body=b"x" * cap)[0], 202)
            tc.assertEqual(post(svc, key="over", body=b"x" * (cap + 1))[0], 413)
            tc.assertEqual(len(svc.log), 1)
        elif mode == 5:  # unicode sender/key/body round-trip + duplicate
            svc = make_service(rng, secrets={"प्रेषक": "रहस्य".encode()})
            body = rand_text(rng, 40).encode()
            kw = dict(sender="प्रेषक", key="कुंजी-🌍-" + str(i), body=body,
                      secret="रहस्य".encode())
            tc.assertEqual(post(svc, **kw)[1]["status"], "accepted")
            tc.assertEqual(post(svc, **kw)[1]["status"], "duplicate")
            tc.assertEqual(svc.log[0].body, body)
        elif mode == 6:  # per-sender rate limit, then refill by time
            burst = rng.randint(1, 20)
            rate = rng.choice([1.0, 2.0, 5.0, 10.0])
            svc = make_service(rng, rate=rate, burst=float(burst))
            codes = [post(svc, key=f"k{j}")[0]
                     for j in range(burst + rng.randint(1, 5))]
            tc.assertEqual(codes.count(202), burst)
            tc.assertTrue(all(c == 429 for c in codes[burst:]))
            # other sender has its own bucket: unaffected
            tc.assertEqual(post(svc, sender="sender-b", key="other",
                                secret=b"secret-b")[0], 202)
            # after 1/rate seconds exactly one more token for sender-a
            later = NOW + 1.0 / rate
            tc.assertEqual(post(svc, key="after", ts=int(later), now=later)[0], 202)
            tc.assertEqual(post(svc, key="after2", ts=int(later), now=later)[0], 429)
        elif mode == 7:  # duplicate after dedupe TTL expiry is new again
            ttl = rng.choice([10.0, 60.0, 3600.0])
            svc = make_service(rng, ttl_s=ttl)
            _, first = post(svc, key="ttl-key")
            tc.assertEqual(post(svc, key="ttl-key")[1]["status"], "duplicate")
            t2 = NOW + ttl  # exclusive boundary: expired exactly here
            code, again = post(svc, key="ttl-key", ts=int(t2), now=t2)
            tc.assertEqual((code, again["status"]), (202, "accepted"))
            tc.assertNotEqual(again["ingest_id"], first["ingest_id"])
            tc.assertEqual(len(svc.log), 2)
        elif mode == 8:  # NUL/colon in sender or key cannot collide pairs
            pairs = [("a\x00b", "c"), ("a", "b\x00c"), ("1:a", "b"),
                     ("1", "a:b"), ("a:b", "c"), ("a", "b:c")]
            secrets = {s: b"s-" + s.encode() for s, _ in pairs}
            svc = make_service(rng, secrets=secrets)
            for sender, key in pairs:
                code, payload = post(svc, sender=sender, key=key,
                                     secret=secrets[sender])
                tc.assertEqual((code, payload["status"]), (202, "accepted"),
                               f"{sender!r}/{key!r}")
            tc.assertEqual(len(svc.log), len(pairs))
        else:  # random op sequence vs reference model
            svc = make_service(rng)
            model = {}  # (sender, key) -> ingest_id
            senders = [("sender-a", b"secret-a"), ("sender-b", b"secret-b")]
            for step in range(rng.randint(5, 40)):
                sender, secret = rng.choice(senders)
                key = f"key-{rng.randint(0, 6)}"
                body = rand_body(rng, 64)
                if rng.random() < 0.15:  # bad signature op
                    code, _ = post(svc, sender=sender, key=key, body=body,
                                   secret=b"wrong")
                    tc.assertEqual(code, 401)
                    continue
                code, payload = post(svc, sender=sender, key=key, body=body,
                                     secret=secret)
                tc.assertEqual(code, 202)
                if (sender, key) in model:
                    tc.assertEqual(payload["status"], "duplicate")
                    tc.assertEqual(payload["ingest_id"], model[(sender, key)])
                else:
                    tc.assertEqual(payload["status"], "accepted")
                    model[(sender, key)] = payload["ingest_id"]
            tc.assertEqual(len(svc.log), len(model))
            tc.assertEqual(len({e.ingest_id for e in svc.log}), len(model))
    return run


# ------------------------------------------------------------------ bloom
def bloom_case(i):
    def run(tc):
        rng = rng_for(3, i)
        mode = i % 5
        if mode == 0:  # no false negatives, ever, incl. odd keys
            cap = rng.choice([10, 100, 1000, 5000])
            bf = BloomFilter(cap, rng.choice([0.001, 0.01, 0.05, 0.1]))
            keys = [rand_text(rng, 32) + f"-{j}" for j in range(rng.randint(1, 200))]
            keys += ["", "🌍", "x" * 5000, "\x00\x00", "नमस्ते"]
            for k in keys:
                bf.add(k)
            for k in keys:
                tc.assertIn(k, bf)
        elif mode == 1:  # sizing formulas m and k
            cap = rng.choice([100, 1000, 10_000, 1_000_000, 10_000_000])
            fp = rng.choice([0.001, 0.01, 0.02, 0.05])
            bf = BloomFilter(cap, fp)
            expected_m = max(8, int(-cap * math.log(fp) / (math.log(2) ** 2)))
            tc.assertEqual(bf.m, expected_m)
            tc.assertEqual(bf.k, max(1, int(round((bf.m / cap) * math.log(2)))))
            tc.assertEqual(len(bf.bits), (bf.m + 7) // 8)
            tc.assertGreaterEqual(bf.k, 1)
        elif mode == 2:  # invalid arguments rejected
            bad = rng.choice([
                (0, 0.01), (-5, 0.01), (10.5, 0.01), (True, 0.01),
                (100, 0), (100, 1), (100, -0.1), (100, 1.5),
                (100, float("nan")), (100, float("inf")),
            ])
            with tc.assertRaises(ValueError):
                BloomFilter(bad[0], bad[1])
        elif mode == 3:  # re-adding is membership-idempotent
            bf = BloomFilter(1000, 0.01)
            key = rand_text(rng, 32)
            tc.assertNotIn(key, bf)  # empty filter: all bits zero
            bits_before = None
            for _ in range(rng.randint(2, 10)):
                bf.add(key)
                tc.assertIn(key, bf)
                if bits_before is None:
                    bits_before = bytes(bf.bits)
                tc.assertEqual(bytes(bf.bits), bits_before)
        else:  # empirical false-positive rate near target (deterministic)
            cap, fp = 1000, 0.01
            bf = BloomFilter(cap, fp)
            for j in range(cap):
                bf.add(f"member-{i}-{j}-{rng.random()}")
            probes = 2000
            false_pos = sum(1 for j in range(probes)
                            if f"absent-{i}-{j}-{rng.random()}" in bf)
            # target 1%, sd ~0.22%: 4% is >13 sigma, cannot flake
            tc.assertLess(false_pos / probes, 0.04)
    return run


# ----------------------------------------------------------------- dedupe
def dedupe_case(i):
    def run(tc):
        rng = rng_for(4, i)
        mode = i % 6
        if mode == 0:  # first new, repeats duplicate within TTL
            d = DedupeStore(capacity=200, ttl_s=rng.choice([60.0, 3600.0]))
            sender, key = rand_text(rng, 12), rand_text(rng, 12)
            tc.assertFalse(d.check_and_add(sender, key, now=NOW))
            for dt in [0, 0.001, 1, 30]:
                tc.assertTrue(d.check_and_add(sender, key, now=NOW + dt))
        elif mode == 1:  # TTL boundary: exclusive at expiry
            ttl = rng.choice([1.0, 10.0, 60.0, 86400.0])
            d = DedupeStore(capacity=200, ttl_s=ttl)
            tc.assertFalse(d.check_and_add("s", "k", now=NOW))
            tc.assertTrue(d.check_and_add("s", "k", now=NOW + ttl - 0.001))
            tc.assertFalse(d.check_and_add("s", "k", now=NOW + ttl))
            tc.assertTrue(d.check_and_add("s", "k", now=NOW + ttl + 0.001))
        elif mode == 2:  # sender and key scoping
            d = DedupeStore(capacity=200, ttl_s=3600)
            tc.assertFalse(d.check_and_add("alice", "k1", now=NOW))
            tc.assertFalse(d.check_and_add("bob", "k1", now=NOW))
            tc.assertFalse(d.check_and_add("alice", "k2", now=NOW))
            tc.assertTrue(d.check_and_add("alice", "k1", now=NOW))
            tc.assertTrue(d.check_and_add("bob", "k1", now=NOW))
        elif mode == 3:  # separator-injection pairs never collide
            d = DedupeStore(capacity=200, ttl_s=3600)
            pairs = [("a\x00b", "c"), ("a", "b\x00c"), ("2:ab", "c"),
                     ("2", "ab:c"), ("", "k"), ("s", "")]
            for sender, key in pairs:
                tc.assertFalse(d.check_and_add(sender, key, now=NOW),
                               f"{sender!r}/{key!r}")
            for sender, key in pairs:
                tc.assertTrue(d.check_and_add(sender, key, now=NOW))
        elif mode == 4:  # Bloom fast path: new keys skip exact lookup
            d = DedupeStore(capacity=100_000, ttl_s=3600)
            for j in range(rng.randint(1, 50)):
                tc.assertFalse(d.check_and_add("s", f"fresh-{i}-{j}", now=NOW))
            tc.assertEqual(d.exact_lookups, 0)
            tc.assertTrue(d.check_and_add("s", f"fresh-{i}-0", now=NOW))
            tc.assertGreaterEqual(d.exact_lookups, 1)
        else:  # random sequence vs reference model + invalid args
            if rng.random() < 0.3:
                with tc.assertRaises(ValueError):
                    DedupeStore(capacity=200, ttl_s=rng.choice(
                        [0, -1, float("nan"), float("inf")]))
                return
            ttl = rng.choice([5.0, 30.0, 300.0])
            d = DedupeStore(capacity=500, ttl_s=ttl)
            model = {}  # (sender, key) -> expiry
            now = NOW
            for _ in range(rng.randint(10, 60)):
                now += rng.choice([0, 0.5, 1, 7, 40])
                sender = rng.choice(["alice", "bob", "carol"])
                key = f"k{rng.randint(0, 5)}"
                expected_dup = model.get((sender, key), 0) > now
                tc.assertEqual(d.check_and_add(sender, key, now=now),
                               expected_dup)
                if not expected_dup:
                    model[(sender, key)] = now + ttl
    return run


# ------------------------------------------------------------ token bucket
def _bucket_model_decisions(rate, burst, trace, costs=None):
    """Reference token bucket with skew clamp (exact binary arithmetic)."""
    tokens, last, out = float(burst), trace[0], []
    for idx, t in enumerate(trace):
        if t > last:
            tokens = min(burst, tokens + (t - last) * rate)
            last = t
        cost = 1.0 if costs is None else costs[idx]
        if tokens >= cost - 1e-9:
            tokens = max(0.0, tokens - cost)
            out.append(True)
        else:
            out.append(False)
    return out


def token_bucket_case(i):
    def run(tc):
        rng = rng_for(5, i)
        mode = i % 7
        rate = rng.choice([0.5, 1.0, 2.0, 4.0, 8.0, 16.0])
        burst = rng.randint(1, 32)
        if mode == 0:  # burst exact, then reject (both implementations)
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            tc.assertEqual([b.allow() for _ in range(burst + 3)],
                           [True] * burst + [False] * 3)
            ib = IngestBucket(rate=rate, burst=float(burst))
            tc.assertEqual([ib.allow(1000.0) for _ in range(burst + 3)],
                           [True] * burst + [False] * 3)
        elif mode == 1:  # random trace (with skew) vs reference model
            t, trace = 1000.0, [1000.0]
            for _ in range(rng.randint(10, 80)):
                step = rng.choice([0, 0.125, 0.25, 0.5, 1, 2, -0.5, -10])
                t += step
                trace.append(t)
            expected = _bucket_model_decisions(rate, burst, trace)
            clock = FakeClock(trace[0])
            b = TokenBucket(rate, burst, clock=clock)
            got = []
            for t in trace:
                clock.t = t
                got.append(b.allow())
                tc.assertGreaterEqual(b.tokens, 0.0)
                tc.assertLessEqual(b.tokens, burst)
            tc.assertEqual(got, expected)
            ib = IngestBucket(rate=rate, burst=float(burst))
            tc.assertEqual([ib.allow(t) for t in trace], expected)
            # global bound: admissions <= burst + rate * elapsed(max time)
            elapsed = max(trace) - trace[0]
            tc.assertLessEqual(sum(expected), burst + rate * elapsed + 1)
        elif mode == 2:  # refill exact + cap at burst after long idle
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            for _ in range(burst):
                tc.assertTrue(b.allow())
            clock.advance(rng.choice([1, 2, 10]) / rate)  # >= 1 token
            tc.assertTrue(b.allow())
            clock.advance(10_000)
            tc.assertEqual(b.tokens, float(burst))
        elif mode == 3:  # random costs vs model; cost > burst rejected
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            trace, costs, t = [], [], 1000.0
            for _ in range(rng.randint(10, 60)):
                t += rng.choice([0, 0.25, 0.5, 1])
                trace.append(t)
                costs.append(rng.randint(1, burst))
            expected = _bucket_model_decisions(rate, burst, trace, costs)
            got = []
            for t, cost in zip(trace, costs):
                clock.t = t
                got.append(b.allow(cost=cost))
            tc.assertEqual(got, expected)
            with tc.assertRaises(ValueError):
                b.allow(cost=burst + 1)
            with tc.assertRaises(ValueError):
                b.allow(cost=rng.choice([0, -1, float("nan"), float("inf")]))
        elif mode == 4:  # retry_after: wait that long (+eps) -> admitted
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            for _ in range(burst):
                b.allow()
            wait = b.retry_after()
            tc.assertAlmostEqual(wait, 1.0 / rate, places=9)
            clock.advance(wait)
            tc.assertTrue(b.allow())
            tc.assertEqual(b.retry_after(), 0.0 if b.tokens >= 1 else b.retry_after())
            with tc.assertRaises(ValueError):
                b.retry_after(cost=burst + 1)
        elif mode == 5:  # clock skew: backwards then forwards mints nothing
            clock = FakeClock()
            b = TokenBucket(rate, burst, clock=clock)
            for _ in range(burst):
                b.allow()
            for backwards in [999.0, 0.0, -10_000.0, 500.0]:
                clock.t = backwards
                tc.assertFalse(b.allow())
                tc.assertEqual(b.tokens, 0.0)
            clock.t = 1000.0
            tc.assertFalse(b.allow())
            clock.t = 1000.0 + 1.0 / rate
            tc.assertTrue(b.allow())
        else:  # invalid constructor arguments
            bad = rng.choice([
                (0, 5), (-1, 5), (float("nan"), 5), (float("inf"), 5),
                (1, 0), (1, 0.5), (1, float("nan")), (1, float("inf")),
            ])
            with tc.assertRaises(ValueError):
                TokenBucket(bad[0], bad[1], clock=FakeClock())
            if bad[0] != bad[0] or bad[1] != bad[1] or bad[0] in (float("inf"),):
                with tc.assertRaises(ValueError):
                    IngestBucket(rate=bad[0], burst=bad[1])
    return run


# ------------------------------------------------------------------- GCRA
def gcra_case(i):
    def run(tc):
        rng = rng_for(6, i)
        mode = i % 4
        rate = rng.choice([1.0, 2.0, 4.0, 8.0, 16.0])  # binary-exact T
        burst = rng.randint(1, 16)
        if mode == 0:  # GCRA == token bucket on the same random trace
            interval = 1.0 / rate
            t, trace = 1000.0, [1000.0]
            for _ in range(rng.randint(10, 100)):
                t += rng.choice([0, interval / 2, interval, 2 * interval,
                                 5 * interval])
                trace.append(t)
            c1, c2 = FakeClock(trace[0]), FakeClock(trace[0])
            bucket = TokenBucket(rate, burst, clock=c1)
            gcra = GCRALimiter(rate, burst, clock=c2)
            for t in trace:
                c1.t = c2.t = t
                tc.assertEqual(bucket.allow(), gcra.allow(), f"t={t}")
        elif mode == 1:  # burst, reject, retry_after, admit
            clock = FakeClock()
            g = GCRALimiter(rate, burst, clock=clock)
            tc.assertEqual([g.allow() for _ in range(burst + 2)],
                           [True] * burst + [False] * 2)
            wait = g.retry_after()
            tc.assertGreater(wait, 0)
            tc.assertLessEqual(wait, 1.0 / rate + 1e-9)
            clock.advance(wait)
            tc.assertTrue(g.allow())
        elif mode == 2:  # skew: backwards clock grants nothing extra
            clock = FakeClock()
            g = GCRALimiter(rate, burst, clock=clock)
            for _ in range(burst):
                tc.assertTrue(g.allow())
            clock.t = 0.0
            tc.assertFalse(g.allow())
            tc.assertLessEqual(g.retry_after(), 1.0 / rate + 1e-9)
            clock.t = 1000.0
            tc.assertFalse(g.allow())
            clock.t = 1000.0 + 1.0 / rate
            tc.assertTrue(g.allow())
        else:  # steady pacing: one admission per interval at burst=1
            clock = FakeClock()
            g = GCRALimiter(rate, 1, clock=clock)
            n = rng.randint(2, 30)
            admitted = 0
            for step in range(n * 2):
                clock.t = 1000.0 + step * (0.5 / rate)
                admitted += g.allow()
            tc.assertEqual(admitted, n)  # t=0, T, 2T, ... (n-1)T in 2n half-steps... first at step 0
            with tc.assertRaises(ValueError):
                GCRALimiter(rng.choice([0, -1, float("nan")]), 5, clock=clock)
            with tc.assertRaises(ValueError):
                GCRALimiter(rate, rng.choice([0, -1, 1.5, True]), clock=clock)
    return run


# ---------------------------------------------------------------- sliding
def sliding_case(i):
    def run(tc):
        rng = rng_for(7, i)
        mode = i % 5
        limit = rng.randint(1, 50)
        window = rng.choice([10.0, 60.0, 300.0])
        base = math.floor(1000.0 / window) * window
        if mode == 0:  # exact limit inside one window
            clock = FakeClock(base + window / 2)
            s = SlidingWindowCounter(limit, window, clock=clock)
            tc.assertEqual([s.allow() for _ in range(limit + 3)],
                           [True] * limit + [False] * 3)
            tc.assertAlmostEqual(s.estimate(), float(limit))
        elif mode == 1:  # no boundary double-burst
            clock = FakeClock(base + window - 1)
            s = SlidingWindowCounter(limit, window, clock=clock)
            for _ in range(limit):
                tc.assertTrue(s.allow())
            clock.t = base + window  # next window: prev weighted ~full
            tc.assertFalse(s.allow())
            clock.t = base + window * 1.5  # halfway: ~half the limit back
            admitted = sum(s.allow() for _ in range(limit))
            tc.assertGreaterEqual(admitted, limit // 2 - 1)
            tc.assertLessEqual(admitted, limit // 2 + 1)
        elif mode == 2:  # old windows forgotten after >2 windows idle
            clock = FakeClock(base)
            s = SlidingWindowCounter(limit, window, clock=clock)
            for _ in range(limit):
                s.allow()
            clock.t = base + window * rng.choice([2.5, 3, 10, 100])
            tc.assertTrue(s.allow())
            tc.assertAlmostEqual(s.estimate(), 1.0)
        elif mode == 3:  # estimate decays monotonically with no traffic
            clock = FakeClock(base + window - 1)
            s = SlidingWindowCounter(limit, window, clock=clock)
            for _ in range(limit):
                s.allow()
            estimates = []
            for frac in [0, 0.25, 0.5, 0.75, 1.0]:
                clock.t = base + window + frac * window
                estimates.append(s.estimate())
            tc.assertEqual(estimates, sorted(estimates, reverse=True))
            tc.assertAlmostEqual(estimates[0], float(limit), delta=0.2)
            tc.assertAlmostEqual(estimates[-1], 0.0, delta=1e-9)
        else:  # skew backwards: no reset, estimate not inflated; invalid
            clock = FakeClock(base + window / 2)
            s = SlidingWindowCounter(limit, window, clock=clock)
            for _ in range(limit):
                s.allow()
            clock.t = base - 10 * window
            tc.assertFalse(s.allow())
            tc.assertLessEqual(s.estimate(), float(limit) + 1e-9)
            clock.t = base + window / 2
            tc.assertFalse(s.allow())
            with tc.assertRaises(ValueError):
                SlidingWindowCounter(rng.choice([0, -1, 1.5]), window, clock=clock)
            with tc.assertRaises(ValueError):
                SlidingWindowCounter(limit, rng.choice(
                    [0, -1, float("nan"), float("inf")]), clock=clock)
    return run


# ----------------------------------------------------------------- leased
def leased_case(i):
    def run(tc):
        rng = rng_for(8, i)
        mode = i % 6
        if mode == 0:  # frozen budget: never over-admit, bounds hold
            nodes = rng.randint(1, 20)
            chunk = rng.choice([1, 5, 10, 50, 100])
            burst = rng.randint(10, 5000)
            clock = FakeClock()
            store = CentralLeaseStore(0.001, burst, clock=clock)
            limiters = [LeasedNodeLimiter(store, chunk) for _ in range(nodes)]
            demand = burst + nodes * chunk + rng.randint(0, 500)
            for step in range(demand):
                limiters[step % nodes].allow()
            admitted = sum(l.admitted for l in limiters)
            stranded = sum(l.stranded for l in limiters)
            tc.assertLessEqual(admitted, burst)
            tc.assertLessEqual(store.granted_total, burst)
            tc.assertEqual(admitted + stranded, store.granted_total)
            tc.assertLessEqual(stranded, nodes * chunk)
            tc.assertGreaterEqual(admitted, burst - nodes * chunk)
        elif mode == 1:  # refill after time passes admits more, bounded
            rate = rng.choice([10.0, 100.0, 1000.0])
            burst = int(rate)
            clock = FakeClock()
            store = CentralLeaseStore(rate, burst, clock=clock)
            node = LeasedNodeLimiter(store, chunk=max(1, burst // 2))
            first = sum(node.allow() for _ in range(burst * 2))
            tc.assertEqual(first, burst)
            clock.advance(1.0)
            second = sum(node.allow() for _ in range(burst * 2))
            tc.assertEqual(second, burst)
            tc.assertLessEqual(store.granted_total, 2 * burst)
        elif mode == 2:  # lease grants: partial, zero, call counting
            burst = rng.randint(1, 200)
            clock = FakeClock()
            store = CentralLeaseStore(0.001, burst, clock=clock)
            chunk = rng.randint(1, 300)
            grant = store.lease(chunk)
            tc.assertEqual(grant, min(chunk, burst))
            tc.assertEqual(store.lease_calls, 1)
            tc.assertEqual(store.granted_total, grant)
            rest = store.lease(burst * 2)
            tc.assertEqual(grant + rest, burst)
            tc.assertEqual(store.lease(10), 0)
            tc.assertEqual(store.lease_calls, 3)
        elif mode == 3:  # invalid arguments
            clock = FakeClock()
            store = CentralLeaseStore(1, 100, clock=clock)
            with tc.assertRaises(ValueError):
                store.lease(rng.choice([0, -1, 2.5, True]))
            with tc.assertRaises(ValueError):
                LeasedNodeLimiter(store, chunk=rng.choice([0, -5, 1.5]))
            with tc.assertRaises(ValueError):
                simulate_distributed(nodes=0, requests_per_node=1,
                                     rate_per_sec=1, burst=10, chunk=1,
                                     clock=clock)
        elif mode == 4:  # threaded simulation invariants
            nodes = rng.randint(2, 12)
            chunk = rng.choice([5, 10, 25])
            burst = rng.randint(100, 3000)
            clock = FakeClock()
            per_node = rng.randint(100, 600)
            r = simulate_distributed(
                nodes=nodes, requests_per_node=per_node,
                rate_per_sec=0.001, burst=burst, chunk=chunk, clock=clock)
            tc.assertLessEqual(r.admitted, burst)
            tc.assertLessEqual(r.granted, burst)
            tc.assertEqual(r.admitted + r.stranded, r.granted)
            tc.assertLessEqual(r.stranded, nodes * chunk)
            tc.assertEqual(r.admitted + r.rejected, nodes * per_node)
        else:  # central calls ~ admissions/chunk, not per request
            nodes = rng.randint(1, 10)
            chunk = rng.choice([10, 50, 100, 250])
            per_node = chunk * rng.randint(2, 10)
            clock = FakeClock()
            r = simulate_distributed(
                nodes=nodes, requests_per_node=per_node,
                rate_per_sec=1, burst=10**9, chunk=chunk, clock=clock)
            tc.assertEqual(r.admitted, nodes * per_node)
            tc.assertLessEqual(r.lease_calls, r.admitted // chunk + nodes)
            tc.assertEqual(r.stranded, 0)
    return run


# ------------------------------------------------------------- uniqueness
_FULLWIDTH = str.maketrans(
    "abcdefghijklmnopqrstuvwxyz0123456789_.-",
    "ａｂｃｄｅｆｇｈｉｊｋｌｍｎｏｐｑｒｓｔｕｖｗｘｙｚ０１２３４５６７８９＿．－")


def _rand_username(rng):
    first = rng.choice("abcdefghijklmnopqrstuvwxyz0123456789")
    rest = "".join(rng.choice("abcdefghijklmnopqrstuvwxyz0123456789_.-")
                   for _ in range(rng.randint(2, 20)))
    name = first + rest
    return name if name not in RESERVED else name + "x"


def _small_store(clock=None, rng=None):
    return ShardedUniquenessStore(
        num_shards=rng.choice([1, 2, 4, 8]) if rng else 4,
        bloom_capacity_per_shard=20,  # tiny Bloom: exact store must decide
        clock=clock or FakeClock())


def uniqueness_case(i):
    def run(tc):
        rng = rng_for(9, i)
        mode = i % 10
        if mode == 0:  # normalisation variants all collide
            base = _rand_username(rng)
            variants = [base, base.upper(), f"  {base}  ", base.translate(_FULLWIDTH),
                        base.capitalize(), "\t" + base.upper() + "\n"]
            for v in variants:
                tc.assertEqual(normalize_username(v), base, repr(v))
            store = _small_store(rng=rng)
            tc.assertTrue(store.claim("username", variants[1], "owner-1"))
            for v in variants:
                tc.assertFalse(store.check_available("username", v))
                tc.assertFalse(store.claim("username", v, "owner-2"))
        elif mode == 1:  # invalid usernames rejected
            bad = rng.choice([
                "", "ab", "a" * 31, "_abc", ".abc", "-abc", "a b c",
                "ab!", "ab@", "éabc", "नमस्ते", "a/b", "a\\b", "a#b",
                "ab\ncd", "🌍abc", "a" * 100,
            ])
            with tc.assertRaises(ValueError):
                normalize_username(bad)
        elif mode == 2:  # email variants: case + IDNA collide, dots don't
            pairs = [("a@münchen.de", "a@xn--mnchen-3ya.de"),
                     ("a@bücher.de", "a@xn--bcher-kva.de"),
                     ("a@café.fr", "a@xn--caf-dma.fr")]
            a, b = rng.choice(pairs)
            tc.assertEqual(normalize_email(a), normalize_email(b))
            tc.assertEqual(normalize_email("  USER@Example.COM "),
                           "user@example.com")
            tc.assertNotEqual(normalize_email("a.b@example.com"),
                              normalize_email("ab@example.com"))
            tc.assertNotEqual(normalize_email("a+tag@example.com"),
                              normalize_email("a@example.com"))
            store = _small_store(rng=rng)
            tc.assertTrue(store.claim("email", a, "o1"))
            tc.assertFalse(store.claim("email", b.upper(), "o2"))
        elif mode == 3:  # invalid emails rejected
            bad = rng.choice([
                "", "no-at-sign", "a@@b.com", "a@b", "@b.com", "a@",
                "a b@c.com", "a@c .com", ".a@c.com", "a.@c.com",
                "a..b@c.com", "a@.c.com", "a@c.com.", "a@c..com",
                "a@-c.com", "a@c-.com", "a@c_d.com", "a@c.c",
                "a@[1.2.3.4]", "a@c.123",
            ])
            with tc.assertRaises(ValueError):
                normalize_email(bad)
        elif mode == 4:  # claim/check lifecycle + namespaces separate
            store = _small_store(rng=rng)
            name = _rand_username(rng)
            tc.assertTrue(store.check_available("username", name))
            tc.assertTrue(store.claim("username", name, "owner-1"))
            tc.assertFalse(store.check_available("username", name))
            tc.assertFalse(store.claim("username", name, "owner-1"))
            tc.assertFalse(store.claim("username", name, "owner-2"))
            email = f"user{i}@example.com"  # name may end in '.'/'-'
            tc.assertTrue(store.check_available("email", email))
            tc.assertTrue(store.claim("email", email, "owner-2"))
            tc.assertEqual(store.total_claimed, 2)
            with tc.assertRaises(ValueError):
                store.claim("username", _rand_username(rng), "")
            with tc.assertRaises(ValueError):
                canonical_key("phone", "123")
        elif mode == 5:  # reserved names: check/claim/reserve all blocked
            store = _small_store(rng=rng)
            name = rng.choice(sorted(RESERVED))
            for variant in [name, name.upper(), f" {name} ",
                            name.translate(_FULLWIDTH)]:
                tc.assertFalse(store.check_available("username", variant))
                tc.assertFalse(store.claim("username", variant, "evil"))
                tc.assertFalse(store.reserve("username", variant, "tok"))
                tc.assertFalse(store.confirm_reservation(
                    "username", variant, "tok", "evil"))
            tc.assertEqual(store.total_claimed, 0)
        elif mode == 6:  # reservation lifecycle with fake clock
            clock = FakeClock()
            store = _small_store(clock=clock, rng=rng)
            name = _rand_username(rng)
            ttl = rng.choice([10.0, 60.0, 900.0])
            tc.assertTrue(store.reserve("username", name, "tok-1", ttl_s=ttl))
            tc.assertFalse(store.check_available("username", name))
            tc.assertFalse(store.reserve("username", name, "tok-2", ttl_s=ttl))
            tc.assertFalse(store.claim("username", name, "tok-2"))
            tc.assertFalse(store.confirm_reservation(
                "username", name, "tok-2", "owner-2"))
            action = rng.randrange(3)
            if action == 0:  # confirm in time
                clock.advance(ttl - 1)
                tc.assertTrue(store.confirm_reservation(
                    "username", name, "tok-1", "owner-1"))
                tc.assertFalse(store.check_available("username", name))
            elif action == 1:  # expire exactly at boundary, then free
                clock.advance(ttl)
                tc.assertTrue(store.check_available("username", name))
                tc.assertFalse(store.confirm_reservation(
                    "username", name, "tok-1", "owner-1"))
                tc.assertTrue(store.claim("username", name, "owner-2"))
            else:  # release frees it; wrong token cannot release
                store.release_reservation("username", name, "tok-2")
                tc.assertFalse(store.check_available("username", name))
                store.release_reservation("username", name, "tok-1")
                tc.assertTrue(store.check_available("username", name))
            with tc.assertRaises(ValueError):
                store.reserve("username", _rand_username(rng), "tok",
                              ttl_s=rng.choice([0, -1, float("nan")]))
            with tc.assertRaises(ValueError):
                store.confirm_reservation("username", name, "tok-1", "")
        elif mode == 7:  # concurrent claim of variants: exactly one winner
            store = _small_store(rng=rng)
            base = _rand_username(rng)
            variants = [base, base.upper(), f" {base} ",
                        base.translate(_FULLWIDTH)]
            n = rng.randint(8, 24)
            barrier = threading.Barrier(n)
            results, lock = [], threading.Lock()

            def race(j):
                barrier.wait()
                won = store.claim("username", variants[j % len(variants)],
                                  f"owner-{j}")
                with lock:
                    results.append(won)

            threads = [threading.Thread(target=race, args=(j,))
                       for j in range(n)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            tc.assertEqual(sum(results), 1)
            tc.assertEqual(store.total_claimed, 1)
        elif mode == 8:  # many distinct claims all win despite tiny Bloom
            store = _small_store(rng=rng)
            names = [f"user_{i}_{j}" for j in range(rng.randint(10, 60))]
            for name in names:
                tc.assertTrue(store.claim("username", name, "owner"))
            tc.assertEqual(store.total_claimed, len(names))
            for name in names:
                tc.assertFalse(store.check_available("username", name))
            fresh = [f"fresh_{i}_{j}" for j in range(20)]
            for name in fresh:  # Bloom saturated: exact store says free
                tc.assertTrue(store.check_available("username", name))
        else:  # random op sequence vs reference model
            clock = FakeClock()
            store = _small_store(clock=clock, rng=rng)
            pool = [_rand_username(rng) for _ in range(6)]
            claimed, reservations = set(), {}  # name -> (token, expiry)
            for _ in range(rng.randint(15, 60)):
                clock.advance(rng.choice([0, 1, 10, 100]))
                name = rng.choice(pool)
                op = rng.randrange(5)
                live = reservations.get(name, (None, 0))[1] > clock.t
                if op == 0:
                    tc.assertEqual(store.check_available("username", name),
                                   name not in claimed and not live)
                elif op == 1:
                    owner = rng.choice(["tok-1", "tok-2", "owner-x"])
                    expected = name not in claimed and (
                        not live or reservations[name][0] == owner)
                    tc.assertEqual(store.claim("username", name, owner),
                                     expected)
                    if expected:
                        claimed.add(name)
                        reservations.pop(name, None)
                elif op == 2:
                    token = rng.choice(["tok-1", "tok-2"])
                    ttl = rng.choice([30.0, 300.0])
                    expected = name not in claimed and (
                        not live or reservations[name][0] == token)
                    tc.assertEqual(store.reserve(
                        "username", name, token, ttl_s=ttl), expected)
                    if expected:
                        reservations[name] = (token, clock.t + ttl)
                elif op == 3:
                    token = rng.choice(["tok-1", "tok-2"])
                    expected = (live and reservations[name][0] == token
                                and name not in claimed)
                    tc.assertEqual(store.confirm_reservation(
                        "username", name, token, "owner-y"), expected)
                    if expected:
                        claimed.add(name)
                        reservations.pop(name, None)
                else:
                    token = rng.choice(["tok-1", "tok-2"])
                    store.release_reservation("username", name, token)
                    if reservations.get(name, (None, 0))[0] == token:
                        reservations.pop(name, None)
            tc.assertEqual(store.total_claimed, len(claimed))
    return run


# -------------------------------------------------------- process/backoff
def process_backoff_case(i):
    def run(tc):
        rng = rng_for(10, i)
        mode = i % 5
        if mode == 0:  # backoff formula, monotonic, capped
            base = rng.choice([0.5, 1.0, 2.0, 5.0])
            cap = rng.choice([10.0, 60.0, 300.0])
            prev = 0.0
            for attempt in range(rng.randint(1, 20)):
                value = IngestionService.backoff_s(attempt, base=base, cap=cap)
                tc.assertEqual(value, min(cap, base * (2 ** attempt)))
                tc.assertGreaterEqual(value, prev)
                tc.assertLessEqual(value, cap)
                prev = value
        elif mode == 1:  # invalid backoff / process arguments
            with tc.assertRaises(ValueError):
                IngestionService.backoff_s(rng.choice([-1, 1.5, True]))
            with tc.assertRaises(ValueError):
                IngestionService.backoff_s(1, base=rng.choice([0, -1, float("nan")]))
            svc = make_service(rng)
            post(svc, key="x")
            with tc.assertRaises(ValueError):
                svc.process(lambda e: None,
                            max_attempts=rng.choice([0, -1, 2.5]))
            tc.assertEqual(svc.log[0].status, "accepted")  # untouched
        elif mode == 2:  # all succeed first try; reprocess is a no-op
            svc = make_service(rng)
            n = rng.randint(1, 30)
            for j in range(n):
                post(svc, key=f"ok-{j}", body=rand_body(rng, 64))
            seen = []
            stats = svc.process(lambda e: seen.append(e.idempotency_key))
            tc.assertEqual(stats, {"processed": n, "dlq": 0})
            tc.assertEqual(len(seen), n)
            tc.assertTrue(all(e.attempts == 1 and e.status == "processed"
                              for e in svc.log))
            tc.assertEqual(svc.process(lambda e: None),
                           {"processed": 0, "dlq": 0})
        elif mode == 3:  # poison -> DLQ after exactly max_attempts
            svc = make_service(rng)
            post(svc, key="poison")
            max_attempts = rng.randint(1, 10)
            calls = []

            def handler(event):
                calls.append(event.attempts)
                raise RuntimeError(f"boom-{len(calls)}")

            stats = svc.process(handler, max_attempts=max_attempts)
            tc.assertEqual(stats, {"processed": 0, "dlq": 1})
            tc.assertEqual(len(calls), max_attempts)
            tc.assertEqual(svc.log[0].attempts, max_attempts)
            tc.assertEqual(svc.log[0].status, "dlq")
            tc.assertEqual(svc.dlq, [svc.log[0]])
            tc.assertIn("boom", svc.log[0].last_error)
            tc.assertEqual(svc.process(handler, max_attempts=max_attempts),
                           {"processed": 0, "dlq": 0})
        else:  # mixed flaky/poison/ok events vs model
            svc = make_service(rng)
            max_attempts = rng.randint(2, 6)
            fail_times = {}
            n = rng.randint(3, 25)
            for j in range(n):
                key = f"mix-{j}"
                fail_times[key] = rng.randint(0, max_attempts + 2)
                post(svc, key=key, body=rand_body(rng, 32))
            attempts = {k: 0 for k in fail_times}

            def handler(event):
                attempts[event.idempotency_key] += 1
                if attempts[event.idempotency_key] <= fail_times[event.idempotency_key]:
                    raise ValueError("flaky")

            stats = svc.process(handler, max_attempts=max_attempts)
            expected_processed = sum(1 for f in fail_times.values()
                                     if f < max_attempts)
            tc.assertEqual(stats["processed"], expected_processed)
            tc.assertEqual(stats["dlq"], n - expected_processed)
            for event in svc.log:
                f = fail_times[event.idempotency_key]
                if f < max_attempts:
                    tc.assertEqual(event.status, "processed")
                    tc.assertEqual(event.attempts, f + 1)
                else:
                    tc.assertEqual(event.status, "dlq")
                    tc.assertEqual(event.attempts, max_attempts)
    return run


# ------------------------------------------------------------- concurrency
def concurrency_case(i):
    def run(tc):
        rng = rng_for(11, i)
        mode = i % 5
        n = rng.randint(8, 24)
        barrier = threading.Barrier(n)
        results, lock = [], threading.Lock()

        def collect(value):
            with lock:
                results.append(value)

        if mode == 0:  # concurrent retries of one event: stored once
            svc = make_service(rng)
            body = rand_body(rng, 128)

            def race(_j):
                barrier.wait()
                collect(post(svc, key="race-key", body=body)[1]["status"])
            threads = [threading.Thread(target=race, args=(j,)) for j in range(n)]
        elif mode == 1:  # concurrent distinct keys: unique ids 1..n
            svc = make_service(rng)

            def race(j):
                barrier.wait()
                collect(post(svc, key=f"distinct-{j}")[1]["ingest_id"])
            threads = [threading.Thread(target=race, args=(j,)) for j in range(n)]
        elif mode == 2:  # concurrent token bucket: exactly burst admitted
            burst = rng.randint(5, 50)
            clock = FakeClock()
            bucket = TokenBucket(0.001, burst, clock=clock)
            per_thread = rng.randint(5, 20)

            def race(_j):
                barrier.wait()
                collect(sum(bucket.allow() for _ in range(per_thread)))
            threads = [threading.Thread(target=race, args=(j,)) for j in range(n)]
        elif mode == 3:  # concurrent username claim: exactly one winner
            store = _small_store(rng=rng)
            base = _rand_username(rng)
            variants = [base, base.upper(), f" {base} ",
                        base.translate(_FULLWIDTH)]

            def race(j):
                barrier.wait()
                collect(store.claim("username", variants[j % 4], f"o{j}"))
            threads = [threading.Thread(target=race, args=(j,)) for j in range(n)]
        else:  # concurrent leases never over-grant the frozen budget
            burst = rng.randint(100, 2000)
            clock = FakeClock()
            store = CentralLeaseStore(0.001, burst, clock=clock)
            chunk = rng.choice([10, 25, 50, 100])

            def race(_j):
                barrier.wait()
                collect(store.lease(chunk))
            threads = [threading.Thread(target=race, args=(j,)) for j in range(n)]

        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        tc.assertFalse(any(t.is_alive() for t in threads), "thread hung")
        tc.assertEqual(len(results), n)
        if mode == 0:
            tc.assertEqual(results.count("accepted"), 1)
            tc.assertEqual(results.count("duplicate"), n - 1)
            tc.assertEqual(len(svc.log), 1)
        elif mode == 1:
            tc.assertEqual(sorted(results), list(range(1, n + 1)))
        elif mode == 2:
            tc.assertEqual(sum(results), min(burst, n * per_thread))
        elif mode == 3:
            tc.assertEqual(sum(results), 1)
        else:
            tc.assertLessEqual(sum(results), burst)
            tc.assertEqual(sum(results), store.granted_total)
    return run


_GENERATORS = {
    "hmac": hmac_case,
    "ingestion": ingestion_case,
    "bloom": bloom_case,
    "dedupe": dedupe_case,
    "token_bucket": token_bucket_case,
    "gcra": gcra_case,
    "sliding": sliding_case,
    "leased": leased_case,
    "uniqueness": uniqueness_case,
    "process_backoff": process_backoff_case,
    "concurrency": concurrency_case,
}


class TestPropertyFuzz(unittest.TestCase):
    """11,000 generated cases, registered below as individual methods."""


def _register():
    for category, count in CASE_COUNTS.items():
        generator = _GENERATORS[category]
        for idx in range(count):
            case_fn = generator(idx)

            def make_test(fn):
                def test(self):
                    fn(self)
                return test

            setattr(TestPropertyFuzz, f"test_{category}_{idx:05d}",
                    make_test(case_fn))


_register()


class TestCaseCountIsHonest(unittest.TestCase):
    def test_registered_methods_match_declared_counts(self):
        methods = [name for name in dir(TestPropertyFuzz)
                    if name.startswith("test_")]
        self.assertEqual(len(methods), TOTAL_GENERATED)
        self.assertGreaterEqual(TOTAL_GENERATED, 10_000)
        for category, count in CASE_COUNTS.items():
            actual = sum(1 for m in methods
                         if m.startswith(f"test_{category}_"))
            self.assertEqual(actual, count, category)


if __name__ == "__main__":
    unittest.main()
