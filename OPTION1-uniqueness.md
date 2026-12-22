# 10 Billion Accounts — Username/Email Uniqueness

**Author:** Akash Dudhbhate
**Challenge:** Rover system-design challenge, option 1 (complete design)
**Companion:** `prototype/uniqueness.py` + `prototype/test_uniqueness.py`
(17 tests) + `prototype/benchmark_uniqueness.py`

## Summary

Answer "is this username/email taken?" in milliseconds for 10 billion
accounts, and guarantee two people can never claim the same identity —
even racing at the same instant. The core split: **the availability
check is advisory and fast (Bloom filter); the claim is atomic and is
the source of truth (unique constraint).** A Bloom false positive
costs one extra lookup, never a wrong answer; a race is settled by
serialising claims per key on its shard, so exactly one claim wins.

## 1. Requirements and assumptions

- 10B existing accounts; check latency in milliseconds (p99 target
  < 10 ms for the check, dominated by one network hop).
- No race: concurrent claims of the same normalised identity → exactly
  one success.
- No OOM: the working set must not require holding 10B keys in RAM as
  a naive hash set.
- Normalisation is part of correctness: `Akash`, ` AKASH ` and
  full-width `ＡＫＡＳＨ` are one identity.
- Email existence must not leak (privacy/enumeration, §6).

Assumptions: usernames follow a stated policy (3–30 chars,
`[a-z0-9_.-]` after normalisation); emails are verified by a
confirmation link before the account is fully active; ordering across
different keys is irrelevant.

## 2. Back-of-envelope math

| Quantity | Value |
|---|---|
| Accounts | 10,000,000,000 |
| Bloom filter @ 1% FP | m = −n·ln p/(ln 2)² ≈ 95.9 Gbit ≈ **12 GB**, k ≈ 7 |
| Bloom filter @ 0.1% FP | ≈ 18 GB, k ≈ 10 |
| Naive exact hash set in RAM | 10B × ~50–100 B/key ≈ **500 GB–1 TB** — rejected |
| Shards (example) | 1,024 → ~9.8M accounts/shard |
| Bloom per shard @ 1% FP | ~12 MB — fits RAM trivially, per node |
| Exact store per shard | ~9.8M rows on SSD (RocksDB/Postgres), unique index |
| Check, name free (common at signup) | Bloom negative → **zero exact lookups** |
| Check, name taken / FP | 1 exact lookup on 1 shard |

Takeaway: memory is solved by the Bloom tier (12 GB total, sharded);
correctness is solved by the atomic claim; latency is solved by
routing each key to exactly one shard (consistent hashing of the
normalised key), so there is no scatter-gather and no cross-shard
coordination on the hot path.

## 3. Design

```
Signup UI ── check(username) ──► API ── normalise ──► shard = hash(key)
                                                        │
                                    Bloom (RAM): absent ┤→ available (fast)
                                                 maybe  ┤→ exact store lookup
Signup submit ── claim(username, owner) ──► same shard:
                                    atomic insert-if-absent (UNIQUE index)
                                    → won: create account
                                    → lost: "just taken, pick another"
```

- **Normalise first, always:** NFKC unicode normalisation → trim →
  casefold → policy validation. Emails additionally IDNA-encode the
  domain (unicode and punycode forms collide). Dots/plus-tags in the
  local part are *not* stripped — that is Gmail-specific policy;
  stripping globally would merge distinct mailboxes elsewhere.
  Documented trade-off, tested.
- **Namespaces:** keys are `u:<username>` / `e:<email>`, so a username
  and an email can never collide with each other.
- **Reserved names** (`admin`, `support`, …) are rejected before any
  store access.
- **Advisory check vs. atomic claim:** the check can race (two users
  both see "available"); that is fine because the claim re-checks
  atomically. Correctness never depends on the check.
- **Reservation with TTL:** during a multi-step signup, reserve the
  name for ~15 min under a token; confirm converts it to a claim,
  expiry/release frees it. Prevents both mid-signup sniping and
  indefinite squatting.

### Why exactly one claim wins (race argument)

All claims for a key route to the same shard (deterministic hash of
the normalised key). On that shard, claim is an atomic
insert-if-absent — `INSERT ... ON CONFLICT DO NOTHING` against a
UNIQUE index, a conditional write in a KV store, or `SET NX` in Redis.
Atomic insert-if-absent serialises concurrent attempts on that key:
the first commits, the rest observe the conflict and fail. No
distributed lock, no two-phase commit — the unique constraint *is*
the lock, scoped to one key. The prototype models this serialisation
with a per-shard lock and tests 100 threads racing one name:
exactly 1 winner, every run.

### Bloom tier correctness

- No false negatives: a claimed key was added to the Bloom filter, so
  a check for a taken name always says "maybe" → exact lookup → taken.
  It can never wrongly say "available" for a claimed name *through the
  check path* — and even if it did (e.g. Bloom rebuild lag, §5), the
  atomic claim still rejects the duplicate. Defence in depth.
- False positives (~1% of free-name checks) fall through to the exact
  store, which correctly answers "free". Cost: one lookup. Never a
  wrong answer, never a lost signup.
- Deletions (account deletion, released reservation) cannot remove
  Bloom bits; the stale "maybe" just costs exact lookups until the
  filter is rebuilt. A counting/Cuckoo filter is the alternative if
  deletions are frequent; rebuilds are simpler and sufficient here.

## 4. Complexity (DSA)

- Check: **O(k)** Bloom probes, k ≈ 7, all in RAM; expected exact
  lookups ≈ FP rate (1%) for free names, 1 for taken names.
- Claim: O(k) + one atomic insert on one shard. **O(1)** expected.
- Routing: O(1) hash. Memory: ~1.2 bytes/account in the Bloom tier
  vs. 50–100 bytes exact — the tier split is the whole design.
- Double hashing (Kirsch–Mitzenmacher) derives k positions from one
  SHA-256: `h_i = h1 + i·h2 mod m` (shared with Option 2's prototype).

## 5. Failure modes

| Failure | Behaviour |
|---|---|
| Two claims race | Exactly one wins (atomic insert, §3); loser gets a clean "taken" and suggestions. |
| Bloom node / shard replica down | Route to replica; Bloom is rebuildable state — rebuild by scanning the shard's exact store (snapshot + replay of new claims). During rebuild, checks fall back to exact lookups: slower, still correct. |
| Crash between exact claim and Bloom add | Check may briefly say "available" for a taken name (advisory only); claim path still rejects duplicates; reconciliation scan re-adds missing keys to Bloom. Correctness never depended on Bloom. |
| Hot shard (viral name, botnet checking one name) | Per-IP/per-session rate limits on check (Option 3 machinery); Bloom-negative answers are RAM-only and cheap; claim contention is per-key, not global. |
| Shard full / growth past 10B | Add shards, rehash ranges (consistent hashing moves ~1/N of keys); Bloom sized with headroom, FP rate degrades gracefully, exact store unaffected. |
| Reservation squatting | TTL expiry frees names; per-session reservation caps; confirm requires completing signup. |
| Unicode confusables (homoglyphs) | NFKC + casefold + restricted charset for usernames; display-name impersonation is a separate moderation problem, stated honestly. |

## 6. Security and privacy

- **Enumeration:** an availability endpoint inherently reveals whether
  a *username* exists (acceptable — usernames are public). For
  *email*, never confirm existence: signup responds generically
  ("if this email can be registered, we've sent a link") and the
  verification email settles it privately.
- **Rate-limit the check endpoint** (per IP/session, Option 3) and
  require CAPTCHA after thresholds — bulk harvesting of taken/free
  names is the abuse case.
- Timing: Bloom-negative vs. exact-lookup paths have different
  latency; for email, pad/branch to a uniform response path so timing
  doesn't leak existence. For usernames this doesn't matter.
- Normalisation before storage prevents duplicate identities via
  case/unicode tricks; reserved-name list prevents impersonation of
  system roles.

## 7. Testing and measured results

Prototype: `prototype/uniqueness.py`, 17 unit tests, all passing:

- Normalisation: case/space/full-width unicode collide; invalid
  usernames rejected; email IDNA forms collide; dots *not* stripped
  (documented policy).
- Store: check→claim→taken; case variants collide; username/email
  namespaces separate; reserved names rejected.
- Bloom: 100 free-name checks = 100 Bloom negatives, **0 exact
  lookups**; with a deliberately tiny Bloom (forced false positives)
  answers stay correct via exact confirmation.
- Concurrency: **100 threads claim one name → exactly 1 winner**;
  200 threads claim distinct names → all win.
- Reservations: blocks others, wrong token cannot confirm, TTL
  expiry frees the name, release frees it immediately.

Measured (`benchmark_uniqueness.py`, single process, this machine):
200,000 claims in ~1.96 s (~102k claims/s); 200,000 mixed checks
(half taken, half free) in ~1.63 s (~123k checks/s) with exactly the
100,000 free names answered by Bloom negative and 100,000 exact
lookups for taken names. Honest scope: Python single-process numbers
prove O(k) logic and the lookup-avoidance property; production latency
is one RAM probe or one shard lookup plus a network hop, and
throughput scales by adding shards (keys are independent).

Production testing beyond the prototype: race test against the real
unique index under load; Bloom rebuild drill; shard failover;
enumeration rate-limit test; normalisation fuzzing (unicode corpus).

### Proven patterns (not invented here)
- Bloom filter fast path + exact confirmation: Bloom (1970); the same
  tiering used by storage engines (RocksDB/LevelDB Bloom filters) and
  by Option 2's dedupe design in this submission.
- Atomic insert-if-absent as the race arbiter: UNIQUE constraints /
  conditional writes are the standard database answer to
  check-then-insert races (the check-then-act anti-pattern is exactly
  what this design avoids).
- Consistent hashing for shard routing: Karger et al. (1997), standard
  in Dynamo/Cassandra-style stores.
- NFKC + casefold identity normalisation: Unicode standard practice
  for caseless matching.

## 8. What I would build first (MVP order)

1. Normalisation + atomic claim on a UNIQUE index (correctness first,
   no Bloom yet — exact lookups everywhere).
2. Sharding by key hash when one node's exact store is the bottleneck.
3. Bloom tier per shard when check traffic makes exact lookups costly.
4. Reservations, enumeration rate limits, rebuild tooling.
