# Audit checklist — code quality, DSA, security

Scope: `prototype/*.py` (stdlib only, no dependencies) and the three
design docs. Every item below was checked by running code, not by
reading alone; the test suite is the evidence.

## Correctness / scenarios covered by tests

- Ingestion: accept, duplicate retry (same `ingest_id` returned),
  50-thread concurrent retries stored exactly once, 100 concurrent
  distinct keys get unique ids, empty body/key → 400, body at cap
  accepted / one byte over → 413, unicode body + idempotency key,
  poison event → DLQ after bounded attempts, flaky handler recovers,
  backoff sequence capped.
- Security: HMAC tamper, wrong secret, unknown sender, replayed old
  timestamp, timestamp exactly at ±300 s boundary (accepted) and
  301 s (rejected), sender clock ahead within tolerance.
- Dedupe: duplicate detection, same key different sender, TTL expiry
  with exclusive boundary (at `now == expiry` treated as new), Bloom
  fast path skips exact lookups, invalid Bloom `fp_rate` rejected.
- Rate limiting: burst then refill, exact-boundary refill, clock
  stepping backwards then forwards mints no free tokens (token
  bucket, GCRA and sliding counter), concurrent exact burst,
  leased nodes never over-admit, concurrent leases never over-grant,
  frozen-budget cap proof.
- Uniqueness: normalisation (case/trim/full-width unicode), reserved
  names, email IDNA domain collision, 100-thread claim race has
  exactly one winner, reservation TTL boundary, invalid arguments.

## DSA / complexity

| Component | Time | Extra memory | Notes |
|---|---|---|---|
| Bloom add/check | O(k), k≈7 | ~1.2 bytes/key @1% FP | double hashing, no false negatives |
| Dedupe check | O(k) expected | exact store per live key | Bloom-negative skips exact lookup |
| Token bucket / GCRA | O(1) | O(1) per key (GCRA: 1 timestamp) | lazy refill, no timers |
| Sliding window counter | O(1) | 2 counters per key | bounded estimate error |
| Leased limiter admission | O(1) local | O(1) per node | central op once per chunk |
| Uniqueness check/claim | O(k) expected | Bloom + exact per shard | hash routing O(1), one shard per key |
| Ingestion accept | O(k) + body HMAC O(n) | event stored once | duplicates never re-stored |

## Security review

- HMAC-SHA256 over `timestamp + "." + raw_body`, constant-time
  comparison (`hmac.compare_digest`), ±300 s replay window.
- Cheap checks first: size cap before signature work bounds CPU per
  request; unknown sender and bad signature both → 401 (no oracle
  distinguishing them in the response body).
- No dangerous primitives in the prototype: no `eval`/`exec`,
  `pickle`, subprocess, shell, MD5/SHA1, or network/file I/O.
- Secrets are constructor-injected bytes, never logged or printed;
  benchmark output contains counts only.
- Rate limiting is per sender, so one noisy/compromised sender
  cannot starve others; duplicates get 202 so retry storms stop.
- Clock-skew handling: monotonic-style clamping in limiters means an
  NTP step backwards cannot mint tokens or reset counters.
- Production gaps stated honestly in DESIGN.md: secret rotation,
  TLS, PII scrubbing before archive, encryption at rest.

## Code quality

- `python3 -m py_compile prototype/*.py` — clean.
- Module docstrings on every file; public functions documented;
  type hints on public APIs (`from __future__ import annotations`).
- No TODO/FIXME/debug prints in library code; `print` exists only in
  `benchmark*.py`, where printed results are the purpose.
- Deterministic tests: injectable clocks everywhere time matters,
  no sleeps, no network, stdlib `unittest` only.
- `.gitignore` excludes `__pycache__/` and `*.pyc`.

## Numbers consistency

- 1 TB/day ÷ 86,400 s = 11.6 MB/s; at 2 KB avg ≈ 5,800 req/s.
- Bloom @1% FP: 10M keys ≈ 12 MB; 10B keys ≈ 12 GB (same formula,
  1000× keys → 1000× memory). k ≈ 7 in both.
- 100M/min = 1.67M req/s.
- Test counts in README match `python3 -m unittest` output.

## Property/fuzz suite (11,000 generated cases)

`prototype/test_property_fuzz.py` registers 11,000 seeded,
deterministic cases as individual `unittest` methods (plus one
meta-test asserting the count), so `python3 -m unittest` reporting
**11,083 tests** is the exact executed count — no subTest inflation.
Full suite runtime ~9.2 s, verified OK on two consecutive runs.

Categories: HMAC tamper/replay/malformed-signature (1,600),
ingestion accept/duplicate/rate-limit/TTL/model-vs-implementation
(1,600), Bloom no-false-negatives + empirical FP rate (1,000),
dedupe TTL/scope/model (1,000), token-bucket invariants vs a
reference model for both implementations (1,400), GCRA ==
token-bucket equivalence (900), sliding-window boundary/skew (600),
leased distributed bounds (600), username/email normalisation
collisions, invalid forms, reservations, model (1,600),
process/DLQ/backoff (500), seeded concurrency races (200).

Real bugs found by probing/fuzzing and fixed, each now covered:
- `verify_signature` raised `TypeError` on non-ASCII/bytes signatures
  (attacker-controlled input) — now returns `False`.
- Dedupe key `sender + NUL + key` collided across pairs containing
  NUL — now length-prefixed.
- Reserved usernames (`admin`, ...) could be claimed via
  reserve + confirm — both paths now block reserved names;
  empty/non-string owners and tokens rejected.
- Email validation accepted `a@-c.com`, `a@c_d.com`, `a..b@c.com`,
  one-letter TLDs, bracket domains — now rejected.
- NaN/inf rate, burst, TTL, window and cost values were accepted —
  constructors now require finite values; cost > burst rejected
  (it could never be admitted, so `retry_after` was a lie).
- GCRA `retry_after` exploded under backwards clock skew — clamped.
- Sliding-window estimate could inflate under skew — fraction clamped.
- Float lease chunks granted fractional tokens — integer-only.
- `backoff_s(-5)` and `process(max_attempts=0)` silently misbehaved
  — now `ValueError`.
- Ingestion token bucket at epoch timestamps refilled to 0.999999
  tokens (float spacing at ~1.8e9) and wrongly 429'd — 1e-6 epsilon.

## Line-by-line review + coverage (22 Dec 2026, second pass)

Method: full verbose run captured and analysed per file/category
(11,078 at start of pass: 18 edge + 21 ingestion + 11,001 fuzz incl.
meta-test + 21 rate limiter + 17 uniqueness, every line `... ok`,
zero failures/errors/skips); then every line of `ingestion.py`,
`rate_limiter.py`, `uniqueness.py` read individually; coverage
measured with stdlib `sys.monitoring` line events over the full
suite (no `coverage` package installed). Doc numbers re-derived:
1 TB/day = 11.57 MB/s, ~5,787 req/s @2 KB, 6 h backlog = 250 GB,
7-day dedupe ≈ 3.51B keys @5,800/s, Bloom 10M ≈ 12.0 MB / 10B ≈
12.0 GB / 100k = 117 KiB, k=7, 100M/min = 1.667M/s — all match docs.
Benchmarks re-run: ingestion 54,770 req/s (stored 20,000/20,000),
uniqueness ~105k claims/s + ~110k checks/s, limiters 0.72M–1.93M
checks/s, leased central calls exactly 1,000 per 1M checks.

Coverage before this pass's new tests: ingestion 200/202 executable
lines (99.0%), rate_limiter 196/197 (99.5%), uniqueness 151/154
(98.1%). The 6 missed lines were validation raises, GCRA
`retry_after` before first use, IDNA failure, and
confirm-after-direct-claim; tests for all were added, so those lines
are now exercised (suite is now 11,083 tests).

New bugs found by line review and fixed, with regression tests:
- Non-finite/non-numeric integer arguments (`BloomFilter(inf)`,
  GCRA burst, lease chunk, shard count, `max_body`, `max_attempts`)
  raised `OverflowError`/`TypeError` from `int()` instead of the
  documented `ValueError` — all now validated finite + numeric.
- `backoff_s(10_000)` overflowed converting `2**attempt` to float —
  now caps before exponentiating.
- `verify_signature` accepted a bool/non-finite timestamp — rejected.
- `normalize_username(None)` / `normalize_email(None)` raised
  `TypeError`; oversize email local part (>64) / address (>254)
  accepted — now `ValueError` (RFC 5321 limits).
- One attempted tightening (rejecting usernames ending in `.`) was
  reverted: the fuzz suite treats trailing-dot names as valid
  variants of one identity, and either policy is defensible if
  consistent — consistency with the tested model wins.

Known prototype limitations (documented, not hidden): exact dedupe
store and `_ids` map never evict expired entries in-process
(production: TTL index/log compaction); Bloom filter saturates past
capacity so FP rate rises (production: rotate/resize filters);
`process()` computes backoff but does not sleep or schedule;
single global lock in `IngestionService.accept` models per-partition
serialisation, it is not a throughput claim.
