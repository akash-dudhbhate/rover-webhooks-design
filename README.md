# Rover Challenge — 1 TB/Day Webhooks

**Ack only after the event is durably in the log — a downstream
crash becomes disk backlog, not data loss. Dedupe is tiered
(Bloom → exact store → unique index), delivery at-least-once with
idempotent consumers: effectively-once, stated honestly.**

> **Proof, one command:** `cd prototype && python3 -m unittest`
> → **11,099 tests pass** (~9s, stdlib only). Benchmark: 24,000
> requests with retries → exactly 20,000 stored, duplicates once.
> This is Rover's ingestion problem in miniature: high-volume
> events, dedupe, durability, replay.

System-design submission by Akash Dudhbhate. Main pick:
**Option 2 — 1 TB/Day Webhooks**. Options 1 and 3 are also built
out completely, each with a tested prototype. Start with
`DESIGN.md`; `ai-chat-history.html` holds the complete
challenge-related AI chat history as requested.

## Contents

- `DESIGN.md` — **Option 2 (main): 1 TB/Day Webhooks.** Requirements,
  back-of-envelope math, API contract, log-first architecture, tiered
  deduplication (Bloom → exact store → unique index), rate limiting,
  HMAC security + replay defence, failure-mode table, data model,
  observability/SLOs, trade-offs, testing plan.
- `OPTION1-uniqueness.md` — **Option 1: 10 Billion Accounts.**
  Normalisation, sharding, Bloom fast path (12 GB @ 1% FP for 10B),
  atomic claim as race arbiter, reservations, enumeration privacy.
- `OPTION3-rate-limiter.md` — **Option 3: 100M/Min Rate Limiter.**
  1.67M req/s, token bucket / GCRA / sliding counter, leased
  distributed buckets with bounded-error proof, Redis Lua atomicity,
  failure modes, security.
- `APPENDIX-other-options.md` — original short outlines (option 4,
  Cross-Region Money Ledger, remains an outline).
- `prototype/` — stdlib-only Python prototypes of the core logic for
  options 1, 2 and 3, with unit tests and benchmarks.
- `AUDIT.md` — code-quality / DSA / security audit checklist.
- `ai-chat-history.html` — complete challenge-related AI chat history
  (22 Dec 2026), as requested; unrelated personal topics omitted for privacy.
- `COST-OPS.md`, `WALKTHROUGH.md`, `EVALUATION.md` — cost model,
  defence Q&A, neutral scoring. Start with DESIGN.md (main pick).

## Run the prototype tests and benchmarks

```bash
cd prototype
python3 -m unittest             # 11,099 tests, all passing (~9s)
python3 -m unittest test_property_fuzz  # 11,001 generated cases only
python3 benchmark.py            # Option 2 ingestion simulation
python3 benchmark_uniqueness.py # Option 1 claims/checks
python3 benchmark_rate_limiter.py # Option 3 limiter checks
```

No dependencies beyond the Python standard library.

## Measured results (this machine, single process, 22 Dec 2026)

```
Ran 11,099 tests in ~9.2s — OK (two consecutive full runs, 22 Dec 2026)
  = 82 hand-written tests (21 ingestion + 21 rate limiter
    + 17 uniqueness + 23 edge cases)
  + 11,000 generated property/fuzz cases (test_property_fuzz.py,
    each registered as its own unittest method, seeded/deterministic:
    1,600 HMAC + 1,600 ingestion + 1,000 Bloom + 1,000 dedupe
    + 1,400 token bucket + 900 GCRA + 600 sliding window
    + 600 leased + 1,600 uniqueness + 500 process/backoff
    + 200 concurrency races)
  + 1 meta-test asserting the registered count matches exactly

Option 2: 24,000 requests (20,000 unique + 4,000 retries) in ~0.35-0.41s
          = ~59,000-70,000 req/s; stored exactly 20,000 (duplicates once);
          Bloom FP 1.02% vs 1% target, 117 KiB @ 100k capacity
Option 1: 200,000 claims ~100k/s, all won; 200,000 mixed checks
          ~126k/s; free names answered by Bloom with 0 exact lookups;
          100 threads racing one name -> exactly 1 winner (test)
Option 3: token bucket ~0.82M checks/s, GCRA ~1.34M/s, sliding
          counter ~1.16M/s; leased x50 nodes: 1M checks with exactly
          1,000 central lease calls (1 per 1,000 checks), 0 stranded;
          frozen-budget test proves admissions never exceed the cap
```

Honest reading: these prove the logic is correct and O(1)/O(k) cheap —
duplicates stored once, exactly one claim winner under races, zero
rate-limit overshoot with bounded under-admission. They are **not**
production capacity claims: production throughput is bounded by the
durable log (Option 2), shard stores (Option 1) and gateway fleet
(Option 3), and scales horizontally in each design.
