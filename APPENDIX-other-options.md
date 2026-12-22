# Appendix — Outlines for Options 1, 3, 4

Main submission is Option 2 (`DESIGN.md`). Options 1, 3 and 4 have since been built out as complete designs
with tested prototypes — `OPTION1-uniqueness.md`,
`OPTION3-rate-limiter.md`, `OPTION4-money-ledger.md`; outlines
below are kept as the original short versions.

## Option 1 — 10 Billion Accounts (username/email uniqueness)

**Problem:** check if a username/email is taken, in milliseconds,
10B accounts, no two people grabbing the same name simultaneously,
no OOM.

**Math:** 10B names × ~20 bytes ≈ 200 GB raw — too much for one node's
RAM as a naive set with overhead (Python/Java set: 500 GB+). A Bloom
filter at 1% FP is ~12 GB (10 bits/key); at 0.1% FP ~18 GB.

**Design:**
- Normalise first (case-fold, Unicode NFC, trim; email: lowercase
  domain, provider-specific rules documented) — uniqueness is defined
  on the normalised form, and this is where most bugs live.
- **Bloom filter tier** for "definitely available" fast path (no false
  negatives ⇒ never wrongly rejects a taken name as free... careful:
  Bloom "absent" = definitely not taken; "present" = maybe taken →
  check exact store). Shard by `hash(name)`.
- **Exact store** (sharded KV / DB) with a **unique index** as the
  source of truth. The race is won/lost at insert: atomic
  `INSERT ... ON CONFLICT DO NOTHING` / CAS — check-then-insert is a
  race; the unique constraint *is* the lock.
- Signup flow: Bloom check (UX hint, instant) → exact check → reserve
  via atomic insert in `pending` state with TTL (abandoned signups
  release the name) → confirm on verification.
- Consistency: strong for the claim itself (single-shard atomic op per
  name, since shard = hash(name)); availability check can be eventually
  consistent because the insert is the real gate.
- Abuse: rate-limit availability checks (name enumeration), reserved
  names list, homoglyph/confusable checks for impersonation.

**Key line:** the Bloom filter is an optimisation; correctness comes
from the atomic unique insert, never from the pre-check.

## Option 3 — 100M/Min Rate Limiter (global API cap)

**Problem:** enforce a global cap of 100M requests/min, handle bursts,
survive outage/slow network between regions.

**Math:** 100M/min ≈ 1.67M req/s. A single central counter updated per
request is a bottleneck and a single point of failure; per-request
cross-region coordination is impossible at this rate (RTT ≫ budget).

**Design:**
- **Token bucket** semantics (rate + burst), implemented
  **hierarchically**: edge nodes hold local buckets refilled from
  regional allocators, which draw from a global budget service.
- **Lease-based allocation:** each region/node leases chunks of tokens
  (e.g. 1–5 s worth) from the global service. Local decisions are
  O(1), no per-request network hop; global accuracy is bounded by
  lease size — state the error bound honestly (overshoot ≤ sum of
  outstanding leases).
- Algorithm choice: token bucket over fixed window (boundary burst =
  2× cap) and sliding-window log (memory per request). GCRA is the
  memory-efficient equivalent (one timestamp per key).
- **Outage behaviour:** if the global service is unreachable, nodes
  spend remaining leases, then fall back to a conservative local cap
  (fail-closed for abuse protection vs fail-open for availability —
  choose per API tier and document it).
- Slow network: leases are async/prefetched; clock skew handled by
  monotonic clocks locally, server time only for lease expiry.
- Fairness: per-client buckets under the global cap, so one client
  cannot consume the whole 100M/min.

**Key line:** exact global counting at 1.67M/s across regions is the
wrong goal; bounded-error leased tokens give the cap with local latency.

## Option 4 — Cross-Region Money Ledger

**Problem:** move money between accounts across regions; no cent
created or lost; full audit trail; concurrent transfers.

**Core principle:** double-entry bookkeeping — every transfer is a set
of balanced debit/credit entries summing to zero; balances are derived
from the immutable ledger, never mutated directly.

**Design:**
- **Append-only ledger** as source of truth: `entries(id, tx_id,
  account_id, amount_signed, currency, created_at, idempotency_key)`.
  Corrections are compensating entries, never updates/deletes.
- **Idempotency keys** on every transfer request: retries return the
  original result, never double-apply (same pattern as Option 2).
- **Concurrency:** per-account serialisation (row lock / single-writer
  partition by account) for balance checks; transfers touching two
  accounts lock in a deterministic order (by account_id) to avoid
  deadlock. Check-then-debit inside one atomic transaction.
- **Cross-region:** the hard part. Options: (a) single-writer region
  per account (home region) + async replication for reads — simple,
  correct, latency for remote writes; (b) consensus (Raft/Paxos) per
  shard — strong consistency, operationally heavy; (c) eventual with
  escrow/reservation — risks overdraft, unacceptable for money.
  I would pick (a) with (b) inside each region, and say why.
- **Audit:** immutable entries + hash chaining (each entry includes
  hash of previous) for tamper evidence; reconciliation jobs verify
  sum(debits) = sum(credits) per currency continuously; balance
  snapshots are caches, rebuildable from the ledger.
- **Money representation:** integer minor units (paise/cents), never
  floats; explicit currency on every entry; FX as its own balanced
  transaction with rate recorded.

**Key line:** correctness comes from balanced immutable entries +
atomic per-account serialisation + idempotency; distribution is
contained by giving every account one home writer region.
