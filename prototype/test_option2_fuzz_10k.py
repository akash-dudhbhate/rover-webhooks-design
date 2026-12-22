"""Seeded fuzz/property tests for Option 2 ingestion only.

Run only this file:
    python3 -m unittest test_option2_fuzz_10k -v

The 10,800 unittest methods are generated at import time: every index gets
its own distinct test function (via the factory below) and its own
deterministic seed derived from BASE_SEED, the category, and the index.
No randomness is drawn from global state, so failures reproduce exactly
from the test name alone.
"""
from __future__ import annotations

import hashlib
import hmac
import math
import random
import string
import unittest

from ingestion import (BloomFilter, DedupeStore, IngestionService,
                       TokenBucket, sign, verify_signature)

BASE_SEED = 20_261_222
NOW = 1_800_000_000.0

# Category -> number of generated methods. Total must stay > 10,000.
COUNTS = {
    "hmac": 2_000,
    "bloom": 1_600,
    "dedupe": 1_600,
    "token_bucket": 1_600,
    "accept": 2_200,
    "process_backoff": 1_800,
}
TOTAL = sum(COUNTS.values())
assert TOTAL > 10_000, TOTAL


# ----------------------------------------------------------------- helpers
def _rand_bytes(rng: random.Random, lo: int = 0, hi: int = 64) -> bytes:
    return bytes(rng.randrange(256) for _ in range(rng.randint(lo, hi)))


def _rand_text(rng: random.Random, lo: int = 1, hi: int = 24) -> str:
    alphabet = string.ascii_letters + string.digits + "-_:./"
    return "".join(rng.choice(alphabet) for _ in range(rng.randint(lo, hi)))


def _make_service(rng: random.Random, **kw):
    """Service with a small dedupe Bloom so 10k tests stay fast."""
    secrets = {"sender-a": _rand_bytes(rng, 8, 32),
               "sender-b": _rand_bytes(rng, 8, 32)}
    kw.setdefault("dedupe", DedupeStore(capacity=1_000))
    return IngestionService(secrets=secrets, **kw), secrets


def _post(svc, secrets, sender="sender-a", key="evt-1", body=b'{"ping":1}',
          ts=None, now=NOW, secret=None, signature=None):
    ts = int(now) if ts is None else ts
    if signature is None:
        signature = sign(secrets[sender] if secret is None else secret, ts, body)
    return svc.accept(sender, key, body, signature, ts, now=now)


# -------------------------------------------------------------------- HMAC
def _check_hmac(tc: unittest.TestCase, rng: random.Random, i: int) -> None:
    secret = _rand_bytes(rng, 1, 32)
    body = _rand_bytes(rng, 0, 64)
    ts = rng.randint(1_700_000_000, 1_900_000_000)
    sig = sign(secret, ts, body)
    variant = i % 10

    if variant == 0:  # valid, anywhere inside the tolerance window
        tol = rng.choice([0, 1, 60, 300, 3600])
        now = ts + rng.randint(-tol, tol) if tol else float(ts)
        tc.assertTrue(verify_signature(secret, ts, body, sig,
                                       now=float(now), tolerance_s=tol))
    elif variant == 1:  # tampered body
        evil = body + b"\x00" if rng.random() < 0.5 else bytes([body[0] ^ 1]) + body[1:] if body else b"x"
        tc.assertNotEqual(evil, body)
        tc.assertFalse(verify_signature(secret, ts, evil, sig, now=float(ts)))
    elif variant == 2:  # wrong secret / wrong timestamp in the signature
        if rng.random() < 0.5:
            bad = sign(secret + b"!", ts, body)
        else:
            bad = sign(secret, ts + rng.choice([-2, -1, 1, 2, 999]), body)
        tc.assertFalse(verify_signature(secret, ts, body, bad, now=float(ts)))
    elif variant == 3:  # mutated signature text
        pos = rng.randrange(len(sig))
        flipped = sig[:pos] + ("0" if sig[pos] != "0" else "1") + sig[pos + 1:]
        for bad in (flipped, sig[:-1], sig + "0", "", sig[::-1]):
            if bad != sig:
                tc.assertFalse(verify_signature(secret, ts, body, bad, now=float(ts)))
    elif variant == 4:  # tolerance boundary: exactly tol ok, tol+1 rejected
        tol = rng.choice([1, 60, 300, 86_400])
        direction = rng.choice([-1, 1])
        tc.assertTrue(verify_signature(secret, ts, body, sig,
                                       now=ts + direction * tol, tolerance_s=tol))
        tc.assertFalse(verify_signature(secret, ts, body, sig,
                                        now=ts + direction * (tol + 1),
                                        tolerance_s=tol))
    elif variant == 5:  # malformed signature types never raise, just fail
        for bad in (None, 0, 3.5, [], {}, object(), b"\xff\xfe", "é" * 64):
            tc.assertFalse(verify_signature(secret, ts, body, bad, now=float(ts)))
        # ...but ASCII bytes/bytearray carrying the real digest are accepted.
        tc.assertTrue(verify_signature(secret, ts, body, sig.encode(), now=float(ts)))
        tc.assertTrue(verify_signature(secret, ts, body,
                                       bytearray(sig.encode()), now=float(ts)))
        # Uppercase hex is a different string and must not verify.
        tc.assertEqual(verify_signature(secret, ts, body, sig.upper(),
                                        now=float(ts)), sig.upper() == sig)
    elif variant == 6:  # malformed timestamps
        for bad_ts in (True, False, math.nan, math.inf, -math.inf, "123", None):
            tc.assertFalse(verify_signature(secret, bad_ts, body, sig, now=float(ts)))
    elif variant == 7:  # malformed now / tolerance; zero tolerance is exact
        for bad_now in (math.nan, math.inf, -math.inf):
            tc.assertFalse(verify_signature(secret, ts, body, sig, now=bad_now))
        for bad_tol in (-1, -0.5, math.nan, math.inf):
            tc.assertFalse(verify_signature(secret, ts, body, sig,
                                            now=float(ts), tolerance_s=bad_tol))
        tc.assertTrue(verify_signature(secret, ts, body, sig,
                                       now=float(ts), tolerance_s=0))
        tc.assertFalse(verify_signature(secret, ts, body, sig,
                                        now=float(ts) + 1, tolerance_s=0))
    elif variant == 8:  # sign() matches an independent HMAC-SHA256 oracle
        expected = hmac.new(secret, f"{ts}.".encode() + body,
                            hashlib.sha256).hexdigest()
        tc.assertEqual(sig, expected)
        tc.assertEqual(len(sig), 64)
        tc.assertTrue(all(c in "0123456789abcdef" for c in sig))
        tc.assertEqual(sign(secret, ts, body), sig)  # deterministic
        tc.assertNotEqual(sign(secret, ts, body + b"."), sig)
        tc.assertNotEqual(sign(secret + b".", ts, body), sig)
        tc.assertNotEqual(sign(secret, ts + 1, body), sig)
    else:  # variant 9: float timestamps sign as their repr, not as ints
        fts = ts + rng.choice([0.25, 0.5, 0.75])
        fsig = sign(secret, fts, body)
        tc.assertTrue(verify_signature(secret, fts, body, fsig, now=fts))
        # The int-timestamp signature must not verify for the float ts.
        tc.assertFalse(verify_signature(secret, float(ts), body, sig, now=float(ts)))
        tc.assertTrue(verify_signature(secret, float(ts), body,
                                       sign(secret, float(ts), body), now=float(ts)))


# ------------------------------------------------------------------- Bloom
def _check_bloom(tc: unittest.TestCase, rng: random.Random, i: int) -> None:
    variant = i % 8
    if variant == 0:  # no false negatives, ever
        bf = BloomFilter(capacity=rng.choice([10, 100, 1_000, 10_000]),
                         fp_rate=rng.choice([0.001, 0.01, 0.05, 0.2]))
        keys = [_rand_text(rng) + f"#{j}" for j in range(rng.randint(1, 50))]
        for key in keys:
            bf.add(key)
        tc.assertEqual(bf.count, len(keys))
        for key in keys:
            tc.assertIn(key, bf)
    elif variant == 1:  # sizing math matches the standard formulas
        capacity = rng.choice([1, 2, 7, 100, 999, 10_000, 100_000])
        fp = rng.choice([0.0001, 0.001, 0.01, 0.1, 0.5, 0.9])
        bf = BloomFilter(capacity=capacity, fp_rate=fp)
        expected_m = max(8, int(-capacity * math.log(fp) / (math.log(2) ** 2)))
        tc.assertEqual(bf.m, expected_m)
        tc.assertEqual(bf.k, max(1, int(round((expected_m / capacity) * math.log(2)))))
        tc.assertEqual(len(bf.bits), (bf.m + 7) // 8)
        tc.assertEqual(bf.count, 0)
        tc.assertTrue(all(b == 0 for b in bf.bits))
        tc.assertNotIn(_rand_text(rng), bf)  # empty filter: definitely absent
    elif variant == 2:  # invalid capacity
        bad = [0, -1, -10_000, True, False, math.nan, math.inf, -math.inf,
               1.5, -0.5, 0.1][i // 8 % 11]
        with tc.assertRaises(ValueError):
            BloomFilter(capacity=bad)
        # Integral floats are accepted and behave as the int.
        bf = BloomFilter(capacity=float(rng.choice([10, 100, 1000])))
        bf.add("k")
        tc.assertIn("k", bf)
    elif variant == 3:  # invalid fp_rate
        bad = [0, 1, -0.1, 1.1, 2, math.nan, math.inf, -math.inf,
               True, False][i // 8 % 10]
        with tc.assertRaises(ValueError):
            BloomFilter(capacity=100, fp_rate=bad)
    elif variant == 4:  # re-adding is idempotent in bits, count still grows
        bf = BloomFilter(capacity=1_000)
        key = _rand_text(rng)
        bf.add(key)
        snapshot = bytes(bf.bits)
        repeats = rng.randint(1, 20)
        for _ in range(repeats):
            bf.add(key)
        tc.assertEqual(bytes(bf.bits), snapshot)
        tc.assertEqual(bf.count, 1 + repeats)
        tc.assertIn(key, bf)
    elif variant == 5:  # special keys: empty, NUL, unicode, long, separators
        bf = BloomFilter(capacity=1_000)
        keys = ["", "\x00", "a\x00b", "héllo→世界", "x" * 5_000,
                "a:b:c", " leading and trailing ", "\n\t\r", "🔑" * 50]
        rng.shuffle(keys)
        chosen = keys[:rng.randint(1, len(keys))]
        for key in chosen:
            bf.add(key)
        for key in chosen:
            tc.assertIn(key, bf)
    elif variant == 6:  # positions: k of them, in range, deterministic
        bf = BloomFilter(capacity=rng.choice([10, 100, 5_000]),
                         fp_rate=rng.choice([0.001, 0.01, 0.1]))
        key = _rand_text(rng)
        positions = list(bf._positions(key))
        tc.assertEqual(len(positions), bf.k)
        tc.assertTrue(all(0 <= p < bf.m for p in positions))
        tc.assertEqual(positions, list(bf._positions(key)))
        bf.add(key)
        tc.assertTrue(all(bf.bits[p // 8] >> (p % 8) & 1 for p in positions))
    else:  # variant 7: false positives stay far below a generous bound
        bf = BloomFilter(capacity=1_000, fp_rate=0.01)
        for j in range(200):
            bf.add(f"in-{i}-{j}-{rng.randrange(10**9)}")
        fp = sum(f"out-{i}-{j}" in bf for j in range(200))
        tc.assertLess(fp, 50)  # under-filled 1% filter: expect ~0


# ------------------------------------------------------------------ Dedupe
def _check_dedupe(tc: unittest.TestCase, rng: random.Random, i: int) -> None:
    variant = i % 8
    if variant == 0:  # first sighting new, repeats duplicate, lookup counted
        d = DedupeStore(capacity=10_000)
        sender, key = _rand_text(rng), _rand_text(rng)
        tc.assertFalse(d.check_and_add(sender, key, now=NOW))
        tc.assertEqual(d.exact_lookups, 0)  # Bloom fast path on empty filter
        tc.assertTrue(d.check_and_add(sender, key, now=NOW + 1))
        tc.assertTrue(d.check_and_add(sender, key, now=NOW + 2))
        tc.assertEqual(d.exact_lookups, 2)
    elif variant == 1:  # sender isolation: same key, different senders
        d = DedupeStore(capacity=10_000)
        key = _rand_text(rng)
        senders = [_rand_text(rng) + f"#{j}" for j in range(rng.randint(2, 6))]
        for sender in senders:
            tc.assertFalse(d.check_and_add(sender, key, now=NOW))
        for sender in senders:
            tc.assertTrue(d.check_and_add(sender, key, now=NOW))
    elif variant == 2:  # key isolation: same sender, different keys
        d = DedupeStore(capacity=10_000)
        sender = _rand_text(rng)
        keys = [_rand_text(rng) + f"#{j}" for j in range(rng.randint(2, 10))]
        for key in keys:
            tc.assertFalse(d.check_and_add(sender, key, now=NOW))
        for key in keys:
            tc.assertTrue(d.check_and_add(sender, key, now=NOW + 5))
    elif variant == 3:  # TTL: duplicate before expiry, new exactly at expiry
        ttl = rng.choice([1, 10, 60, 3600, 86_400])
        d = DedupeStore(capacity=10_000, ttl_s=ttl)
        sender, key = _rand_text(rng), _rand_text(rng)
        tc.assertFalse(d.check_and_add(sender, key, now=NOW))
        tc.assertTrue(d.check_and_add(sender, key, now=NOW + ttl - 0.001))
        tc.assertFalse(d.check_and_add(sender, key, now=NOW + ttl))  # exclusive
        tc.assertTrue(d.check_and_add(sender, key, now=NOW + ttl))
        tc.assertFalse(d.check_and_add(sender, key, now=NOW + 2 * ttl))
    elif variant == 4:  # re-adding after expiry restarts the TTL window
        ttl = rng.choice([5, 30, 600])
        d = DedupeStore(capacity=10_000, ttl_s=ttl)
        t0 = NOW + rng.randint(0, 10_000)
        tc.assertFalse(d.check_and_add("s", "k", now=t0))
        tc.assertFalse(d.check_and_add("s", "k", now=t0 + ttl + 100))
        # New expiry is measured from the re-add, not the original insert.
        tc.assertTrue(d.check_and_add("s", "k", now=t0 + 2 * ttl + 99))
        tc.assertFalse(d.check_and_add("s", "k", now=t0 + 2 * ttl + 100))
    elif variant == 5:  # make_key is injective for separator-laden pairs
        a, b, c = _rand_text(rng, 1, 6), _rand_text(rng, 1, 6), _rand_text(rng, 1, 6)
        pairs = [((a + "\x00" + b, c), (a, b + "\x00" + c)),
                 ((a + ":" + b, c), (a, b + ":" + c)),
                 ((f"{len(a)}:{a}", b), (a, b)),
                 ((a, ""), ("", a))]
        (s1, k1), (s2, k2) = pairs[rng.randrange(len(pairs))]
        tc.assertNotEqual((s1, k1), (s2, k2))
        tc.assertNotEqual(DedupeStore.make_key(s1, k1),
                          DedupeStore.make_key(s2, k2))
        d = DedupeStore(capacity=10_000)
        tc.assertFalse(d.check_and_add(s1, k1, now=NOW))
        tc.assertFalse(d.check_and_add(s2, k2, now=NOW))  # not a collision
        tc.assertTrue(d.check_and_add(s1, k1, now=NOW))
        tc.assertTrue(d.check_and_add(s2, k2, now=NOW))
    elif variant == 6:  # invalid TTL / capacity
        bad_ttl = [0, -1, -3600, math.nan, math.inf, -math.inf][i // 8 % 6]
        with tc.assertRaises(ValueError):
            DedupeStore(capacity=100, ttl_s=bad_ttl)
        with tc.assertRaises(ValueError):
            DedupeStore(capacity=rng.choice([0, -5, True, math.nan]))
        d = DedupeStore(capacity=100, ttl_s=0.001)
        tc.assertFalse(d.check_and_add("s", "k", now=NOW))
        tc.assertFalse(d.check_and_add("s", "k", now=NOW + 1))
    else:  # variant 7: random sequence vs an exact expiry-dict oracle
        ttl = rng.choice([10, 50, 200])
        d = DedupeStore(capacity=10_000, ttl_s=ttl)
        oracle: dict[tuple[str, str], float] = {}
        senders = [f"s{j}" for j in range(3)]
        keys = [f"k{j}" for j in range(4)]
        now = NOW
        for _ in range(30):
            now += rng.choice([0, 0, 1, 5, 20, 100])
            sender, key = rng.choice(senders), rng.choice(keys)
            expected = oracle.get((sender, key), -math.inf) > now
            tc.assertEqual(d.check_and_add(sender, key, now=now), expected)
            if not expected:
                oracle[(sender, key)] = now + ttl
        tc.assertLessEqual(d.exact_lookups, 30)


# ------------------------------------------------------------- TokenBucket
def _check_token_bucket(tc: unittest.TestCase, rng: random.Random, i: int) -> None:
    variant = i % 8
    if variant == 0:  # burst drains exactly, then refuses
        burst = rng.randint(1, 10)
        bucket = TokenBucket(rate=0.0, burst=burst)
        tc.assertEqual(bucket.tokens, burst)
        tc.assertIsNone(bucket.updated)
        t0 = rng.uniform(0, 10_000)
        for _ in range(burst):
            tc.assertTrue(bucket.allow(t0))
        for _ in range(3):
            tc.assertFalse(bucket.allow(t0))
        tc.assertEqual(bucket.tokens, 0.0)
    elif variant == 1:  # one refill interval earns exactly one token
        rate = rng.choice([0.5, 1.0, 2.0, 10.0, 100.0])
        burst = rng.randint(1, 5)
        bucket = TokenBucket(rate=rate, burst=burst)
        t0 = rng.uniform(0, 1_000)
        for _ in range(burst):
            tc.assertTrue(bucket.allow(t0))
        tc.assertFalse(bucket.allow(t0))
        tc.assertTrue(bucket.allow(t0 + 1.0 / rate))
        tc.assertFalse(bucket.allow(t0 + 1.0 / rate))
    elif variant == 2:  # refill is capped at burst, however long the wait
        burst = rng.randint(1, 8)
        bucket = TokenBucket(rate=rng.choice([1.0, 10.0, 1000.0]), burst=burst)
        t0 = rng.uniform(0, 1_000)
        for _ in range(burst):
            tc.assertTrue(bucket.allow(t0))
        t1 = t0 + rng.choice([10**4, 10**6, 10**8])
        tc.assertTrue(bucket.allow(t1))
        tc.assertLessEqual(bucket.tokens, burst)
        for _ in range(burst - 1):
            tc.assertTrue(bucket.allow(t1))
        tc.assertFalse(bucket.allow(t1))
    elif variant == 3:  # fractional tokens accumulate across calls
        rate = rng.choice([2.0, 4.0, 5.0, 20.0])
        bucket = TokenBucket(rate=rate, burst=1)
        t0 = rng.uniform(0, 1_000)
        tc.assertTrue(bucket.allow(t0))
        tc.assertFalse(bucket.allow(t0 + 0.5 / rate))   # half a token: no
        tc.assertTrue(bucket.allow(t0 + 1.0 / rate))    # accumulated to one
        tc.assertFalse(bucket.allow(t0 + 1.0 / rate))
    elif variant == 4:  # clock stepping backwards mints no tokens
        rate = rng.choice([1.0, 2.0, 10.0])
        bucket = TokenBucket(rate=rate, burst=1)
        t0 = rng.uniform(1_000, 10_000)
        tc.assertTrue(bucket.allow(t0))
        tc.assertFalse(bucket.allow(t0))
        tc.assertFalse(bucket.allow(t0 - rng.uniform(1, 500)))  # backwards
        tc.assertFalse(bucket.allow(t0))  # returning must not grant refill
        tc.assertTrue(bucket.allow(t0 + 1.0 / rate))
        tc.assertFalse(bucket.allow(t0 + 1.0 / rate))
    elif variant == 5:  # zero burst never allows; zero rate never refills
        bucket = TokenBucket(rate=rng.choice([0.0, 1.0, 100.0]), burst=0)
        for t in (0.0, 1.0, 10**6):
            tc.assertFalse(bucket.allow(t))
        burst = rng.randint(1, 5)
        bucket = TokenBucket(rate=0.0, burst=burst)
        for _ in range(burst):
            tc.assertTrue(bucket.allow(0.0))
        tc.assertFalse(bucket.allow(10**9))
    elif variant == 6:  # invalid rate / burst
        bad = [-1, -0.5, math.nan, math.inf, -math.inf][i // 8 % 5]
        with tc.assertRaises(ValueError):
            TokenBucket(rate=bad, burst=1)
        with tc.assertRaises(ValueError):
            TokenBucket(rate=1, burst=bad)
        ok = TokenBucket(rate=0, burst=0)  # zeroes are valid
        tc.assertFalse(ok.allow(0.0))
    else:  # variant 7: random monotonic sequence vs an oracle simulation
        rate = rng.choice([0.0, 0.5, 1.0, 3.0, 10.0])
        burst = rng.choice([0.0, 1.0, 2.5, 5.0])
        bucket = TokenBucket(rate=rate, burst=burst)
        tokens, updated = float(burst), None
        now = rng.uniform(0, 100)
        for _ in range(40):
            now += rng.choice([0, 0, 0.01, 0.1, 0.5, 1, 5])
            if updated is not None and now > updated:
                tokens = min(burst, tokens + (now - updated) * rate)
                updated = now
            elif updated is None:
                updated = now
            expected = tokens >= 1.0 - 1e-6
            if expected:
                tokens = max(0.0, tokens - 1.0)
            tc.assertEqual(bucket.allow(now), expected)
            tc.assertAlmostEqual(bucket.tokens, tokens, places=9)


# ------------------------------------------------------------------ accept
def _check_accept(tc: unittest.TestCase, rng: random.Random, i: int) -> None:
    variant = i % 11
    if variant == 0:  # happy path: 202, id 1, event fields stored verbatim
        svc, secrets = _make_service(rng)
        sender = rng.choice(["sender-a", "sender-b"])
        key, body = _rand_text(rng), _rand_bytes(rng, 1, 200)
        code, payload = _post(svc, secrets, sender=sender, key=key, body=body)
        tc.assertEqual(code, 202)
        tc.assertEqual(payload, {"status": "accepted", "ingest_id": 1})
        tc.assertEqual(len(svc.log), 1)
        event = svc.log[0]
        tc.assertEqual((event.ingest_id, event.sender_id, event.idempotency_key,
                        event.body, event.received_at, event.attempts,
                        event.status),
                       (1, sender, key, body, NOW, 0, "accepted"))
        tc.assertEqual(svc.dlq, [])
    elif variant == 1:  # duplicate retry: same id, stored once, body may differ
        svc, secrets = _make_service(rng)
        key = _rand_text(rng)
        code, first = _post(svc, secrets, key=key, body=_rand_bytes(rng, 1, 50))
        tc.assertEqual((code, first["status"]), (202, "accepted"))
        for _ in range(rng.randint(1, 4)):
            code, payload = _post(svc, secrets, key=key,
                                  body=_rand_bytes(rng, 1, 50), now=NOW + 10)
            tc.assertEqual(code, 202)
            tc.assertEqual(payload, {"status": "duplicate",
                                     "ingest_id": first["ingest_id"]})
        tc.assertEqual(len(svc.log), 1)
    elif variant == 2:  # isolation across senders and across keys; ids sequential
        svc, secrets = _make_service(rng)
        key = _rand_text(rng)
        ids = []
        for sender, k in [("sender-a", key), ("sender-b", key),
                          ("sender-a", key + "-2"), ("sender-b", key + "-2")]:
            code, payload = _post(svc, secrets, sender=sender, key=k,
                                  body=_rand_bytes(rng, 1, 20))
            tc.assertEqual((code, payload["status"]), (202, "accepted"))
            ids.append(payload["ingest_id"])
        tc.assertEqual(ids, [1, 2, 3, 4])
        tc.assertEqual(len(svc.log), 4)
    elif variant == 3:  # empty sender / key / body -> 400, nothing stored
        svc, secrets = _make_service(rng)
        body = _rand_bytes(rng, 1, 20)
        cases = [("", "k", body), ("sender-a", "", body),
                 ("sender-a", "k", b""), ("", "", b"")]
        sender, key, payload_body = cases[rng.randrange(len(cases))]
        code, payload = svc.accept(sender, key, payload_body, "00" * 32,
                                   int(NOW), now=NOW)
        tc.assertEqual(code, 400)
        tc.assertIn("error", payload)
        tc.assertEqual(svc.log, [])
        # A rejected request consumes no ingest_id.
        code, payload = _post(svc, secrets)
        tc.assertEqual(payload["ingest_id"], 1)
    elif variant == 4:  # size boundary: max_body ok, max_body+1 -> 413 (pre-auth)
        max_body = rng.randint(1, 64)
        svc, secrets = _make_service(rng, max_body=max_body)
        oversized = _rand_bytes(rng, max_body + 1, max_body + 10)
        # 413 wins even with a garbage signature: size is checked first.
        code, _ = _post(svc, secrets, body=oversized, signature="00" * 32)
        tc.assertEqual(code, 413)
        tc.assertEqual(svc.log, [])
        code, payload = _post(svc, secrets, body=_rand_bytes(rng, max_body, max_body))
        tc.assertEqual((code, payload["ingest_id"]), (202, 1))
    elif variant == 5:  # auth failures -> 401, nothing stored or deduped
        svc, secrets = _make_service(rng)
        key, body = _rand_text(rng), _rand_bytes(rng, 1, 50)
        mode = rng.randrange(5)
        if mode == 0:      # unknown sender
            code, _ = svc.accept("nobody", key, body,
                                 sign(b"x", int(NOW), body), int(NOW), now=NOW)
        elif mode == 1:    # wrong secret
            code, _ = _post(svc, secrets, key=key, body=body,
                            secret=secrets["sender-a"] + b"!")
        elif mode == 2:    # body tampered after signing
            code, _ = _post(svc, secrets, key=key, body=body + b"x",
                            signature=sign(secrets["sender-a"], int(NOW), body))
        elif mode == 3:    # stale timestamp
            old = int(NOW) - rng.randint(301, 100_000)
            code, _ = _post(svc, secrets, key=key, body=body, ts=old)
        else:              # far-future timestamp
            future = int(NOW) + rng.randint(301, 100_000)
            code, _ = _post(svc, secrets, key=key, body=body, ts=future)
        tc.assertEqual(code, 401)
        tc.assertEqual(svc.log, [])
        # The failed attempt did not burn the idempotency key or an id.
        code, payload = _post(svc, secrets, key=key, body=body)
        tc.assertEqual((code, payload["status"], payload["ingest_id"]),
                       (202, "accepted", 1))
    elif variant == 6:  # rate limit: burst accepted, then 429 (even duplicates)
        burst = rng.randint(1, 3)
        svc, secrets = _make_service(rng, rate=0.0, burst=burst)
        for j in range(burst):
            code, _ = _post(svc, secrets, key=f"k{j}")
            tc.assertEqual(code, 202)
        code, payload = _post(svc, secrets, key="one-too-many")
        tc.assertEqual(code, 429)
        tc.assertIn("retry_after_s", payload)
        # Quota is checked before dedupe, so a duplicate retry also 429s
        # while the bucket is empty.
        code, _ = _post(svc, secrets, key="k0")
        tc.assertEqual(code, 429)
        tc.assertEqual(len(svc.log), burst)
    elif variant == 7:  # 429/auth failures burn neither key, id, nor (auth) token
        svc, secrets = _make_service(rng, rate=1.0, burst=1)
        # Auth failure must not consume the single token.
        code, _ = _post(svc, secrets, key="a", secret=b"wrong-secret")
        tc.assertEqual(code, 401)
        code, payload = _post(svc, secrets, key="a")
        tc.assertEqual((code, payload["ingest_id"]), (202, 1))
        code, _ = _post(svc, secrets, key="b")
        tc.assertEqual(code, 429)
        # After refill, the rate-limited key is accepted as new, not duplicate.
        code, payload = _post(svc, secrets, key="b", now=NOW + 1)
        tc.assertEqual((code, payload["status"], payload["ingest_id"]),
                       (202, "accepted", 2))
    elif variant == 8:  # ids only advance on accepted events, whatever interleaves
        svc, secrets = _make_service(rng, max_body=8)
        expected_id = 1
        for step in range(rng.randint(4, 10)):
            action = rng.randrange(4)
            if action == 0:
                code, payload = _post(svc, secrets, key=f"evt-{step}",
                                      body=b"12345678")
                tc.assertEqual((code, payload["ingest_id"]), (202, expected_id))
                expected_id += 1
            elif action == 1:
                code, _ = _post(svc, secrets, key=f"bad-{step}",
                                body=b"12345678", secret=b"nope")
                tc.assertEqual(code, 401)
            elif action == 2:
                code, _ = _post(svc, secrets, key=f"big-{step}",
                                body=b"123456789")
                tc.assertEqual(code, 413)
            else:
                code, _ = svc.accept("sender-a", "", b"x", "00" * 32,
                                     int(NOW), now=NOW)
                tc.assertEqual(code, 400)
        tc.assertEqual(len(svc.log), expected_id - 1)
        tc.assertEqual([e.ingest_id for e in svc.log],
                       list(range(1, expected_id)))
    elif variant == 9:  # signature tolerance boundary through accept()
        svc, secrets = _make_service(rng)
        direction = rng.choice([-1, 1])
        edge = int(NOW) + direction * 300
        code, payload = _post(svc, secrets, key="edge", ts=edge)
        tc.assertEqual((code, payload["status"]), (202, "accepted"))
        beyond = int(NOW) + direction * 301
        code, _ = _post(svc, secrets, key="beyond", ts=beyond)
        tc.assertEqual(code, 401)
        tc.assertEqual(len(svc.log), 1)
    else:  # variant 10: invalid service config; burst=0 service 429s valid mail
        bad_configs = [{"max_body": 0}, {"max_body": -1}, {"max_body": True},
                       {"max_body": 1.5}, {"max_body": math.nan},
                       {"max_body": math.inf}, {"rate": -1}, {"burst": -1},
                       {"rate": math.nan}, {"burst": math.inf}]
        with tc.assertRaises(ValueError):
            _make_service(rng, **bad_configs[i // 11 % len(bad_configs)])
        svc, secrets = _make_service(rng, rate=0.0, burst=0)
        code, _ = _post(svc, secrets)
        tc.assertEqual(code, 429)
        tc.assertEqual(svc.log, [])


# --------------------------------------------------------- process/backoff
def _check_process_backoff(tc: unittest.TestCase, rng: random.Random, i: int) -> None:
    variant = i % 9
    backoff = IngestionService.backoff_s
    if variant == 0:  # backoff formula: min(cap, base * 2**attempt), monotonic
        base = rng.choice([0.1, 0.5, 1.0, 2.0, 5.0])
        cap = rng.choice([10.0, 60.0, 300.0, 3600.0])
        seq = [backoff(a, base=base, cap=cap) for a in range(13)]
        for attempt, value in enumerate(seq):
            tc.assertAlmostEqual(value, min(cap, base * 2**attempt))
        tc.assertEqual(seq, sorted(seq))
        float_attempt = rng.randint(0, 12)  # integral floats are accepted
        tc.assertAlmostEqual(backoff(float(float_attempt), base=base, cap=cap),
                             seq[float_attempt])
    elif variant == 1:  # backoff cap: huge attempts cannot overflow
        cap = rng.choice([1.0, 30.0, 300.0])
        base = rng.choice([0.5, 1.0, 10.0])
        for attempt in (20, 100, 1023, 1024, 10_000, 10**6):
            tc.assertEqual(backoff(attempt, base=base, cap=cap), cap)
        tc.assertEqual(backoff(0, base=cap * 2, cap=cap), cap)  # base over cap
        tc.assertEqual(backoff(0, base=base, cap=cap * 100), base)
    elif variant == 2:  # invalid backoff arguments
        bad_calls = [lambda: backoff(-1), lambda: backoff(1.5),
                     lambda: backoff(True), lambda: backoff(math.nan),
                     lambda: backoff(math.inf), lambda: backoff(0, base=0),
                     lambda: backoff(0, base=-1), lambda: backoff(0, cap=0),
                     lambda: backoff(0, cap=-5), lambda: backoff(0, base=math.nan),
                     lambda: backoff(0, cap=math.inf)]
        with tc.assertRaises(ValueError):
            bad_calls[i // 9 % len(bad_calls)]()
    elif variant == 3:  # process success: each event once, rerun is a no-op
        svc, secrets = _make_service(rng)
        n = rng.randint(1, 8)
        for j in range(n):
            _post(svc, secrets, key=f"evt-{j}", body=_rand_bytes(rng, 1, 20))
        seen = []
        stats = svc.process(lambda e: seen.append(e.idempotency_key))
        tc.assertEqual(stats, {"processed": n, "dlq": 0})
        tc.assertEqual(seen, [f"evt-{j}" for j in range(n)])
        tc.assertTrue(all(e.status == "processed" and e.attempts == 1
                          for e in svc.log))
        tc.assertEqual(svc.process(lambda e: seen.append("again")),
                       {"processed": 0, "dlq": 0})
        tc.assertEqual(len(seen), n)
    elif variant == 4:  # flaky handler succeeds within the attempt budget
        svc, secrets = _make_service(rng)
        _post(svc, secrets)
        failures = rng.randint(0, 4)
        calls = {"n": 0}

        def flaky(_event):
            calls["n"] += 1
            if calls["n"] <= failures:
                raise RuntimeError(f"try again {calls['n']}")

        stats = svc.process(flaky, max_attempts=failures + rng.randint(1, 3))
        tc.assertEqual(stats, {"processed": 1, "dlq": 0})
        tc.assertEqual(calls["n"], failures + 1)
        tc.assertEqual(svc.log[0].attempts, failures + 1)
        tc.assertEqual(svc.log[0].status, "processed")
        tc.assertEqual(svc.dlq, [])
    elif variant == 5:  # poison event exhausts attempts and lands in the DLQ
        svc, secrets = _make_service(rng)
        _post(svc, secrets)
        max_attempts = rng.randint(1, 6)
        message = _rand_text(rng)

        def boom(_event):
            raise RuntimeError(message)

        stats = svc.process(boom, max_attempts=max_attempts)
        tc.assertEqual(stats, {"processed": 0, "dlq": 1})
        tc.assertEqual(svc.dlq, svc.log)
        tc.assertEqual(svc.log[0].status, "dlq")
        tc.assertEqual(svc.log[0].attempts, max_attempts)
        tc.assertEqual(svc.log[0].last_error, message)
        # DLQ events are not retried by a later process() call.
        tc.assertEqual(svc.process(boom, max_attempts=max_attempts),
                       {"processed": 0, "dlq": 0})
        tc.assertEqual(svc.log[0].attempts, max_attempts)
    elif variant == 6:  # mixed batch: stats, statuses, DLQ order match oracle
        svc, secrets = _make_service(rng)
        n = rng.randint(2, 10)
        poison = {j for j in range(n) if rng.random() < 0.4}
        for j in range(n):
            _post(svc, secrets, key=f"evt-{j}")
        max_attempts = rng.randint(1, 4)

        def handler(event):
            if int(event.idempotency_key.split("-")[1]) in poison:
                raise ValueError("poison")

        stats = svc.process(handler, max_attempts=max_attempts)
        tc.assertEqual(stats, {"processed": n - len(poison), "dlq": len(poison)})
        tc.assertEqual([e.idempotency_key for e in svc.dlq],
                       [f"evt-{j}" for j in sorted(poison)])
        for j, event in enumerate(svc.log):
            if j in poison:
                tc.assertEqual((event.status, event.attempts),
                               ("dlq", max_attempts))
            else:
                tc.assertEqual((event.status, event.attempts), ("processed", 1))
    elif variant == 7:  # max_attempts validation happens before any delivery
        svc, secrets = _make_service(rng)
        _post(svc, secrets)
        bad = [0, -1, 1.5, True, math.nan, math.inf][i // 9 % 6]
        calls = []
        with tc.assertRaises(ValueError):
            svc.process(lambda e: calls.append(e), max_attempts=bad)
        tc.assertEqual(calls, [])
        tc.assertEqual((svc.log[0].status, svc.log[0].attempts), ("accepted", 0))
        # An integral float budget is accepted.
        stats = svc.process(lambda e: calls.append(e),
                            max_attempts=float(rng.randint(1, 5)))
        tc.assertEqual(stats, {"processed": 1, "dlq": 0})
    else:  # variant 8: empty log / exactly-exhausted flaky / error types
        mode = rng.randrange(3)
        svc, secrets = _make_service(rng)
        if mode == 0:
            tc.assertEqual(svc.process(lambda e: None),
                           {"processed": 0, "dlq": 0})
        elif mode == 1:
            # Fails exactly max_attempts times: would succeed next try,
            # but the budget is spent, so it must DLQ.
            _post(svc, secrets)
            max_attempts = rng.randint(1, 5)
            calls = {"n": 0}

            def flaky(_event):
                calls["n"] += 1
                if calls["n"] <= max_attempts:
                    raise RuntimeError("not yet")

            stats = svc.process(flaky, max_attempts=max_attempts)
            tc.assertEqual(stats, {"processed": 0, "dlq": 1})
            tc.assertEqual(calls["n"], max_attempts)
        else:
            _post(svc, secrets)
            exc_type = rng.choice([ValueError, KeyError, OSError, ZeroDivisionError])
            message = _rand_text(rng)

            def boom(_event):
                raise exc_type(message)

            stats = svc.process(boom, max_attempts=2)
            tc.assertEqual(stats, {"processed": 0, "dlq": 1})
            tc.assertIn(message, svc.log[0].last_error)


_CHECKERS = {
    "hmac": _check_hmac,
    "bloom": _check_bloom,
    "dedupe": _check_dedupe,
    "token_bucket": _check_token_bucket,
    "accept": _check_accept,
    "process_backoff": _check_process_backoff,
}


# ------------------------------------------------------- method generation
class TestOption2Fuzz10k(unittest.TestCase):
    """10,800 seeded generated methods; see module docstring."""


def _make_test(category: str, index: int, seed: int):
    checker = _CHECKERS[category]

    def test(self):
        checker(self, random.Random(seed), index)

    test.__name__ = f"test_{category}_{index:05d}"
    test.__doc__ = f"{category} fuzz case {index} (seed={seed})"
    return test


for _cat_index, (_category, _count) in enumerate(COUNTS.items()):
    for _index in range(_count):
        _seed = BASE_SEED + _cat_index * 1_000_000 + _index
        setattr(TestOption2Fuzz10k, f"test_{_category}_{_index:05d}",
                _make_test(_category, _index, _seed))
del _cat_index, _category, _count, _index, _seed


if __name__ == "__main__":
    unittest.main()
