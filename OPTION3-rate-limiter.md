# 100M/Minute Rate Limiter

**Author:** Akash Dudhbhate
**Challenge:** Rover system-design challenge, option 3 (second complete design)
**Companion:** `prototype/rate_limiter.py` + `prototype/test_rate_limiter.py`
(21 tests) + `prototype/benchmark_rate_limiter.py`

## Summary

Cap an API at **100 million requests/minute** globally, with per-client
limits, bursts allowed, and correct behaviour when nodes fail or clocks
skew. The core decision: **do not check a central counter per request.**
Edge nodes *lease* chunks of tokens from a central atomic store
(Redis + Lua) and admit locally. This gives a hard guarantee — total
admissions never exceed the global limit — while central load drops by
the chunk size (1000× at chunk = 1000). The only error is bounded
under-admission, proved below.

## 1. Requirements and assumptions

- Global cap 100M/min; per-client (API key / user) caps underneath it.
- Bursts: short spikes above the average rate are allowed up to a
  configured burst; sustained rate is what is capped.
- Decision latency must be negligible vs. request latency (local check).
- A node or the central store failing must not take the API down, and
  must not silently remove the cap.
- Rejected requests get `429` + `Retry-After` (and `X-RateLimit-*`
  headers where per-client), so well-behaved clients back off.

Assumption stated plainly: 100M/min is the *global* budget. A single
client key at 1.67M req/s would be a different (and unrealistic)
problem; per-client limits are far lower and use the same machinery.

## 2. Back-of-envelope math

| Quantity | Value |
|---|---|
| Global rate | 100M ÷ 60 = **1,666,667 req/s** |
| Central check per request | 1.67M atomic ops/s on one hot key — a hotspot by design |
| With lease chunk = 1,000 | 1,667 lease calls/s centrally (1000× less) |
| With lease chunk = 10,000 | 167 lease calls/s; more stranded tokens (below) |
| Stranded bound, N=1,000 nodes, chunk=1,000 | ≤ 1M tokens = 1% of the minute budget = 0.6 s of rate |
| GCRA state per client key | 1 timestamp (8 bytes payload) |
| Exact sliding-log state | 1 entry per admitted request — 100M entries/min: rejected design |

Takeaway: the algorithm per check is trivially cheap (O(1), measured
below); the hard part is *coordination* at 1.67M/s. Leasing removes
coordination from the hot path.

## 3. Algorithm choice (per bucket)

| Algorithm | State/key | Burst behaviour | Verdict |
|---|---|---|---|
| Fixed window counter | 1 counter | **2× burst at window boundary** (limit at 0:59 + limit at 1:00) | Rejected |
| Sliding window log | 1 entry/request | Exact, smooth | Memory impossible at this scale |
| Sliding window counter | 2 counters | Weighted estimate, no boundary burst, small bounded error | Good for per-client minute quotas |
| **Token bucket** | tokens + timestamp | Burst up to bucket size, then exact rate | **Chosen (global + leased)** |
| **GCRA** | 1 timestamp | Identical semantics to token bucket | **Chosen (per-client, millions of keys)** |

GCRA equivalence (implemented and tested against the token bucket on
the same arrival trace): emission interval `T = 1/R`, burst tolerance
`tau = (B-1)·T`; admit at time `t` iff `t ≥ TAT − tau`, then
`TAT = max(TAT, t) + T`. Same decisions, half the state — which matters
when there are millions of client keys.

All three (token bucket, GCRA, sliding counter) are implemented in the
prototype; the design uses token bucket for the leased global budget
and GCRA/sliding-counter for per-client quotas.

## 4. Distributed design: leased token buckets

```
Clients → Edge / API gateway nodes (N of them)
            │  local check: decrement leased balance (no network)
            │  balance = 0 → lease(chunk) ──┐
            ▼                               ▼
          API                        Central store: Redis
                                     one key per budget, Lua script:
                                     refill → check → decrement, atomic
```

- Each node holds a local balance. Admission = local decrement, O(1),
  no network hop, no cross-node lock.
- When the balance hits zero, the node leases another chunk from the
  central store. The lease is one atomic Lua script (below), so two
  nodes can never be granted the same tokens.
- Per-client quotas are checked locally too (GCRA state replicated /
  consistent-hashed by client key to a node, or leased the same way
  for hot keys).

### Bounded-error proof

Claim: **admissions never exceed the global limit; under-admission is
at most N·chunk tokens.**

1. The central store is a token bucket (rate R, burst B). A standard
   invariant: tokens granted up to time t ≤ B + R·(t − t₀). The Lua
   script enforces this atomically — refill is capped at B and a lease
   only decrements what exists.
2. A node admits only against tokens it was granted (local balance
   starts at 0, increases only by leases, decreases per admission).
   So admissions per node ≤ grants per node.
3. Summing: total admissions ≤ total grants ≤ B + R·(t − t₀). ∎
   **Zero overshoot, at any N, any chunk, any race.**
4. Under-admission: tokens granted but not yet used sit in node
   balances; each balance < chunk (a node leases only at zero), so
   stranded ≤ N·(chunk−1) < N·chunk. With N=1,000, chunk=1,000 that
   is ≤1M tokens = 1% of the minute budget, and only in the worst
   instant (traffic stopping everywhere simultaneously). In steady
   state balances turn over and effective error ≈ 0. Smaller chunk =
   less stranding, more central calls: chunk is the explicit knob.

Contrast with the naive alternatives: per-node limit R/N under-admits
badly when traffic is skewed (one hot node rejects while others idle);
per-node limit R overshoots by up to N×. Leasing is strictly better
than both, with a proof instead of a hope.

### Central lease script (Redis Lua, production form)

```lua
-- KEYS[1]=budget key  ARGV: rate, burst, chunk, now_ms (server time)
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or tonumber(ARGV[2])
local ts     = tonumber(state[2]) or tonumber(ARGV[4])
local refill = math.max(0, (ARGV[4] - ts)) / 1000 * ARGV[1]
tokens = math.min(tonumber(ARGV[2]), tokens + refill)
local grant = math.min(tonumber(ARGV[3]), math.floor(tokens))
redis.call('HMSET', KEYS[1], 'tokens', tokens - grant, 'ts', ARGV[4])
return grant
```

Redis executes scripts single-threaded, so refill-check-decrement is
atomic without locks or WATCH retries. Time comes from the server
(`TIME` inside the script in real deployments), so client clock skew
cannot mint tokens. The prototype's `CentralLeaseStore` models exactly
this atomicity with a lock.

## 5. Failure modes

| Failure | Behaviour |
|---|---|
| Edge node crashes | Its stranded balance (≤ chunk) is lost until refill replaces it — bounded under-admission, never overshoot. |
| Central store (Redis) down | Nodes keep admitting from existing balances, then fall back to a local bucket at R/N (conservative) — API stays up, cap approximately held. Choice is explicit: fail *degraded*, not open (unlimited) and not closed (API down). For abuse-sensitive endpoints, fail closed instead — per-endpoint policy. |
| Redis failover / replica promotion | If the budget key is lost, it restarts full (burst B) — bounded one-time overshoot of ≤ B; mitigated by AOF persistence + not sizing B larger than needed. Stated honestly, not hidden. |
| Clock skew (nodes) | Irrelevant to correctness: refill uses central server time; local admission is a counter decrement. |
| Hot client key | Per-client GCRA state is consistent-hashed; a single abusive key is limited locally, and cost-based limiting (below) caps expensive endpoints. |
| Retry storm after 429 | `Retry-After` with jitter guidance; clients that ignore it keep hitting the local check — cheap to reject (no downstream work). |
| Traffic skew across nodes | Leasing adapts: hot nodes lease more often; idle nodes strand ≤ chunk each. No static R/N partition to get wrong. |
| Burst at minute boundary | Token bucket/GCRA have no window boundary — no double-burst (tested for sliding counter too). |

## 6. Security and abuse

- Limit on **authenticated identity** (API key/user) first, IP second.
  Never trust `X-Forwarded-For` unless the proxy chain is controlled —
  otherwise attackers rotate fake IPs to reset their bucket.
- **Cost-based limiting:** expensive endpoints cost more tokens
  (`allow(cost=…)` in the prototype), so the cap reflects real load.
- Layered limits: global (protect the platform) → per-client (fairness)
  → per-IP/ASN (unauthenticated abuse) → per-endpoint cost.
- Rejection is cheap and happens before auth-heavy/downstream work
  where possible, so the limiter itself is not a DoS amplifier.
- Limit responses must not leak other clients' usage; headers show only
  the caller's own quota.

## 7. Complexity (DSA)

- Token bucket / GCRA / sliding counter check: **O(1)** time.
- State: O(1) per key (GCRA: one timestamp). 10M client keys ≈
  80 MB of payload state before store overhead — shardable by key hash.
- Lease: O(1) central op per chunk admissions → central load
  O(admissions / chunk).
- No per-request allocation or log growth; memory is bounded by
  number of keys, not number of requests. Idle keys expire by TTL
  (a GCRA timestamp older than now − tau is equivalent to no state).

## 8. Testing and measured results

Prototype: `prototype/rate_limiter.py`, 21 unit tests, all passing,
deterministic via injected fake clocks:

- Token bucket: burst then reject; refill; cap at burst; `Retry-After`;
  cost > 1; backwards clock mints no tokens; **8 threads × 500 racing
  requests admit exactly the burst (1,000), never more.**
- GCRA: burst, strict pacing, `Retry-After`, and **decision-for-decision
  equivalence with the token bucket** on the same arrival trace.
- Sliding counter: limit enforced; **no boundary double-burst**
  (5 admitted at t=59 does not allow 5 more at t=60); old windows
  forgotten.
- Leased distributed: 20 nodes × 2,000 requests against a frozen
  10,000-token budget — admissions ≤ 10,000 (zero overshoot) and
  ≥ 10,000 − N·chunk (bounded under-admission), exactly as proved;
  central lease calls ≈ admissions/chunk; stranded ≤ N·chunk;
  refill after time admits again.

Measured (`benchmark_rate_limiter.py`, single process, this machine):
token bucket ~0.81M checks/s, GCRA ~1.35M checks/s, sliding counter
~1.13M checks/s in pure Python; leased simulation (50 nodes) 1M checks
with exactly 1,000 central lease calls (1 per 1,000 checks), zero
stranded at completion. Honest scope: Python numbers prove the
algorithms are O(1) and cheap; production reaches 1.67M/s by spreading
local checks across gateway nodes (each check is a counter decrement
in a compiled gateway — far cheaper than Python), while the central
store only sees ~1.7k lease calls/s at chunk=1,000.

Production testing beyond the prototype: load test at 2× global rate
verifying admissions ≤ cap; kill Redis mid-test (degraded mode);
kill edge nodes (stranding bound); clock-skew injection; hot-key test.

### Proven patterns (not invented here)
- Token bucket / GCRA: classic traffic shaping (GCRA is the ATM Forum
  standard algorithm; token buckets are used by major API gateways).
- Sliding-window counter: popularised by Cloudflare's rate-limiting
  write-ups as the memory/accuracy compromise vs. sliding log.
- Atomic check-and-decrement in Redis Lua: the standard documented
  pattern for distributed limiters (single-threaded script execution).
- Leasing/batching to cut coordination: same principle as batching in
  distributed counters and Kafka producer batching — trade a bounded,
  quantified error for orders-of-magnitude less coordination.

## 9. What I would build first (MVP order)

1. Per-client GCRA in the gateway (local state, consistent hashing).
2. Global leased bucket (Redis Lua) with chunk tuned by node count.
3. `429 + Retry-After`, per-endpoint costs, dashboards (admissions,
   rejections, lease rate, stranded estimate).
4. Degraded-mode fallback + game-days (kill Redis, kill nodes).
