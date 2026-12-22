# 1 TB/Day Webhook Ingestion

**Author:** Akash Dudhbhate
**Challenge:** Rover system-design challenge, option 2 (main submission)
**Companion files:** `prototype/` (tested Python prototype of the core
logic), `OPTION1-uniqueness.md` and `OPTION3-rate-limiter.md` (complete
designs + tested prototypes for options 1 and 3),
`APPENDIX-other-options.md` (outline for option 4)

## Summary

Accept 1 TB/day of webhook events from many senders, acknowledge fast,
never lose an accepted event, and never let a sender retry cause the
same event to be processed twice — even when downstream consumers crash.

The core idea: **acknowledge only after the event is durably written to
a log, not after downstream processing.** Ingestion and processing are
decoupled, so a downstream outage becomes disk backlog, not data loss
or sender-facing errors. Deduplication is tiered (Bloom filter → exact
store → unique index), delivery is at-least-once with idempotent
consumers, giving an effectively-once outcome — stated honestly,
because true exactly-once across independent systems is not achievable.

---

## 1. Requirements and assumptions

### Functional
- Accept webhook `POST`s from many senders, each authenticated.
- Acknowledge quickly once the event is safely stored.
- Sender retries are expected and must not double-process an event.
- Deliver to downstream consumers (detection, indexing, alerts)
  at-least-once, with replay from archive by sender/time range.
- Poison events (malformed, crash consumers) must not block the stream.

### Non-functional
- 1 TB/day sustained ingress, 3–5× peaks.
- Survive a downstream outage of hours with zero data loss and no
  sender-facing failure.
- Per-sender fairness: one noisy sender must not starve others.
- Observable end to end: lag, dedupe rate, DLQ depth, ack latency.
- Secure by default: forged or replayed webhooks rejected before any
  expensive work.

### Explicit assumptions
- Senders can provide a stable event ID (strongly preferred, §5).
- Ordering is required per sender only, not globally.
- Payloads are JSON, typically 2–10 KB, hard cap 1 MB.
- Senders retry with backoff on timeout/5xx (standard webhook behaviour);
  our design relies on that retry as the safety net for un-acked events.

## 2. Back-of-envelope math

| Quantity | Value |
|---|---|
| Average ingress | 1 TB ÷ 86,400 s ≈ **11.6 MB/s** |
| Peak ingress (3–5×) | 35–58 MB/s |
| Req/s @ 2 KB avg payload | ~5,800 avg, ~17,000–29,000 peak |
| Req/s @ 10 KB avg payload | ~1,160 avg |
| 6-hour downstream outage backlog | ~250 GB of log (cheap disk) |
| 30-day raw archive | 30 TB → ~3–6 TB after zstd (JSON compresses 5–10×) |
| 7-day dedupe window @ 5,800 ev/s | ~3.5 billion keys worst case |

Takeaways: throughput is easy for a small stateless fleet; the hard
parts are **durability** (ack semantics) and **dedupe state** (3.5B
keys do not fit in RAM as a naive hash set — at ~50–100 bytes/key that
is 175–350 GB). Hence log-first ingestion and tiered dedupe.

Bloom sizing for the fast path: for n keys and false-positive rate p,
`m = -n·ln p / (ln 2)²` bits and `k = (m/n)·ln 2` hashes. For
n = 10M, p = 1%: m ≈ 96 Mbit ≈ **12 MB**, k ≈ 7. Even a 1B-key filter
at p = 1% is ~1.2 GB — shardable per partition. (Verified in the
prototype tests.)

## 3. API contract

```
POST /v1/webhooks/{sender_id}
Headers:
  Idempotency-Key: <sender's stable event id>
  X-Signature:     HMAC-SHA256(secret, timestamp + "." + raw_body)
  X-Timestamp:     <unix seconds>
Body: raw event JSON (size-capped, 1 MB)

Responses:
  202  { "ingest_id": "...", "status": "accepted"  }
  202  { "ingest_id": "...", "status": "duplicate" }
  400  empty body / missing idempotency key
  401  signature invalid / timestamp outside ±300 s tolerance
  413  payload too large
  429  per-sender quota exceeded, with Retry-After
  503  durable write could not be confirmed — sender should retry
```

Design choices in the contract:
- A duplicate retry gets `202 status: duplicate`, not an error: the
  event is safely with us, so the sender should stop retrying.
- `503` only when we cannot confirm the durable write, because then
  the sender's retry is exactly the safety net we want.
- Signature is over `timestamp + "." + raw_body` (Stripe-style), so the
  timestamp cannot be altered to extend a replay window.

## 4. Architecture

```
Senders
  → LB / API gateway        (TLS, size cap, per-sender rate limit)
  → Ingestion service       (stateless: verify HMAC, assign ingest_id,
                             compute idempotency key)
  → Durable log             (Kafka / Redpanda, partitioned by sender_id,
                             acks=all, min ISR ≥ 2, ack after quorum write)
  → Stream processors       (dedupe check → enrich / route)
  → Downstream consumers    (detection, indexing, alerts)
  → Object-storage archive  (raw events, zstd, partitioned date/sender)
  → DLQ + replay tooling
```

Key decisions:
- **Ack after durable log write, before processing.** Sender latency is
  decoupled from downstream health; a downstream crash grows backlog,
  consumers resume from committed offsets.
- **Partition by `sender_id`** (consistent hashing of sender → partition).
  All retries of one event land on the same partition/processor, so
  dedupe is a local check — no cross-node coordination on the hot path.
  Per-sender ordering comes free; large senders get dedicated partitions
  to avoid hot-partition skew.
- **Raw payloads in object storage**, metadata holds a pointer. The hot
  path never writes large blobs into a database.
- **Stateless ingestion** scales horizontally behind the LB; all state
  lives in the log and dedupe store.

### Request flow (happy path)
1. Gateway: TLS, body-size cap, token-bucket check per sender.
2. Ingestion: look up sender secret, verify HMAC + timestamp window.
3. Compute idempotency key; append to log partition for the sender;
   wait for quorum ack (`acks=all`).
4. Return `202 accepted` with `ingest_id`.
5. Stream processor consumes, dedupe-checks (§5), routes to consumers.
6. Archiver writes raw event to object storage; metadata row updated.

Note the dedupe check is deliberately *after* the log write, in the
stream processor — see trade-offs (§10). The prototype performs it at
accept time to demonstrate the logic in one process; the semantics
(duplicate ⇒ stored once, acked as duplicate) are identical.

## 5. Deduplication — the DSA heart

### Idempotency key
- Preferred: sender-provided stable event ID (`Idempotency-Key`).
- Fallback: `SHA-256(sender_id ‖ canonical_payload)`. Honest trade-off:
  two legitimately identical events (e.g. two identical "heartbeat"
  pings) would collapse into one. So the fallback is time-boxed,
  documented to senders, and sender IDs are strongly preferred.
- Key is scoped per sender: `(sender_id, idempotency_key)` is the
  unique tuple, so two senders may reuse the same key safely.

### Tiered store
1. **Bloom filter per partition** — O(k) check, no false negatives.
   "Absent" ⇒ definitely new (the common case) and we skip the exact
   store entirely. Double hashing (Kirsch–Mitzenmacher:
   `h_i = h1 + i·h2 mod m`) derives k positions from one SHA-256.
   A Cuckoo filter is the alternative when deletions/expiry in-filter
   matter; Bloom + TTL'd exact store is simpler here.
2. **Exact store** (Redis / RocksDB) with TTL = dedupe window (7 days),
   consulted only on Bloom "maybe" — this kills Bloom false positives,
   so a false positive costs one lookup, never a lost event.
3. **Unique index** on `(sender_id, idempotency_key)` in metadata as
   the final backstop, catching duplicates that arrive after TTL expiry
   at archive/write time.

Complexity: dedupe check is O(k) expected, k ≈ 7; memory is
~1.2 bytes/key in the Bloom tier vs ~50–100 bytes/key exact — the tier
split is what makes 3.5B keys tractable (exact store holds the window
on SSD-backed RocksDB/Redis cluster, Bloom holds the fast path in RAM).

### Guarantee, stated honestly
Not exactly-once end to end — impossible across independent systems
without distributed transactions on the hot path. The guarantee is
**at-least-once delivery + idempotent processing = effectively-once
outcome**: consumers upsert on `event_id`, the dedupe window (7 days)
is an explicit published contract, and duplicates after the window are
caught by the unique index before they can double-apply.

## 6. Rate limiting and fairness

- **Token bucket per sender** at the gateway (rate + burst), so a
  retry storm from one sender gets `429 + Retry-After` instead of
  degrading everyone. Token bucket chosen over fixed window (no
  boundary double-burst) and leaky bucket (allows legitimate bursts).
- Global concurrency cap + load shedding: shed lowest-priority senders
  first; never shed the durable-write path for accepted traffic.
- Dedicated partitions/quotas for top senders; noisy-neighbour metrics
  per sender (req/s, bytes/s, 429 rate).

## 7. Security

- **HMAC-SHA256 per sender** over `timestamp.body`, verified with
  constant-time comparison (`hmac.compare_digest`) to avoid timing leaks.
- **Replay defence:** ±300 s timestamp tolerance; a captured request
  cannot be replayed later, and the signed timestamp cannot be edited.
  (Residual risk: replay *within* 5 minutes — neutralised by dedupe,
  since the idempotency key is identical.)
- **Cheap checks first:** size cap → rate limit → HMAC, so forged or
  oversized traffic is rejected before expensive work (DoS posture).
- **Secret rotation** without downtime: accept old + new secret during
  the rotation window; per-sender secrets limit blast radius.
- **Data protection:** TLS in transit, encryption at rest, PII/secrets
  scrubbing before archive, audited access to raw payloads — doubly
  important for security telemetry, which may itself contain secrets.
- **No payload trust:** schema validation in stream processors, never
  `eval`/deserialize untrusted formats; poison payloads go to DLQ (§8).

## 8. Failure modes

| Failure | Behaviour |
|---|---|
| Downstream crash | Log backlog grows (~250 GB / 6 h); ingestion unaffected; consumers resume from committed offsets. Alert on consumer lag, not ingestion. |
| Ingestion node crash mid-request | No ack sent ⇒ sender retries; dedupe absorbs it. No silent loss: we never ack before the durable write. |
| Duplicate retry storm | Dedupe returns `202 duplicate`; per-sender token bucket caps the storm; dedupe-hit-rate alert fires. |
| Poison event | Bounded retries, exponential backoff with jitter (1s, 2s, 4s … capped), then DLQ with full payload + error; replay tool re-publishes after a fix. One bad event never blocks its partition. |
| Noisy sender | Per-sender quotas, dedicated partitions, `429 + Retry-After` load-shed. |
| Duplicate after dedupe TTL | Archive unique index catches it; 7-day window is a documented contract. |
| Log broker loss | Quorum replication (`acks=all`, min ISR ≥ 2): an acked event survives a broker loss. |
| Clock skew (sender) | ±300 s tolerance absorbs normal skew; larger skew ⇒ 401 with a clear error so the sender can fix NTP. |
| Archive/object-store outage | Log retention sized to outage tolerance; archiver retries from log, no loss while retention holds. |
| Regional outage | (10× design) regional ingestion cells, async cross-region log replication; senders fail over via DNS. |

## 9. Data model (metadata only)

```
events(
  event_id         PK,
  sender_id,
  idempotency_key  UNIQUE(sender_id, idempotency_key),
  received_at,
  payload_ref      → object storage (bucket/key),
  status,          -- accepted | processed | dlq
  attempts,
  last_error
)
senders(sender_id PK, secret_ref, quota_rate, quota_burst, created_at)
```

Raw payloads never live in the hot DB. Indexes: unique tuple above
(dedupe backstop), `(sender_id, received_at)` for replay/audit queries.

## 10. Observability and operations

- Metrics: ingress req/s + bytes/s per sender, ack latency p50/p99,
  dedupe hit rate, Bloom false-positive rate, consumer lag per
  partition, DLQ depth, archive write failures, 401/429 rates.
- Tracing: `ingest_id` carried end to end (sender POST → log →
  consumer outcome); structured logs keyed by it.
- Replay: re-publish from archive by sender/time range into a shadow
  topic — fix a consumer bug, reprocess history, live traffic untouched.
- Alerts that matter: consumer lag growing, DLQ depth > 0, dedupe hit
  rate spiking (sender retry storm), ack p99 breaching SLO, 401 spike
  (possible attack or broken sender secret rotation).
- SLOs: ack p99 < 200 ms at peak; zero acked-event loss; dedupe
  correctness within the 7-day contract window.

## 11. Trade-offs and alternatives

- **Kafka/Redpanda vs SQS/Kinesis:** Kafka gives replay, per-sender
  partitioning control, retention sized to outage tolerance. Managed
  queues are simpler but weaker on replay/per-sender ordering. At
  1 TB/day with a replay requirement: Kafka. Smaller product: managed.
- **Log-first vs DB-first ack:** DB-first makes the DB the bottleneck
  and couples ingestion availability to it. Log-first is the standard
  ingestion pattern for a reason.
- **Dedupe before vs after ack:** after (in stream processor) keeps
  ingestion latency low and still guarantees effectively-once
  processing; cost is duplicates briefly occupying log space. Before
  ack would add a store lookup to every request's critical path and a
  new availability dependency at the edge.
- **Bloom vs exact-only:** exact-only at 3.5B keys is hundreds of GB of
  RAM; Bloom fast-path removes most lookups for ~1.2 bytes/key.
- **At 10× (10 TB/day):** regional ingestion cells, schema registry +
  binary encoding (Protobuf/Avro) to cut bytes, tiered storage with
  compaction, partition counts rebalanced by sender volume, dedupe
  exact store sharded by `hash(sender_id)`.

## 12. Testing plan

Prototype (`prototype/`, stdlib-only Python) demonstrates and tests the
core logic; 21 unit tests, all passing:

- HMAC: valid signature accepted; tampered body, wrong secret, and
  stale-timestamp replay rejected.
- Bloom: no false negatives over 5,000 keys; false-positive rate sane
  at capacity; sizing math (~12 MB / k≈7 for 10M keys @ 1%).
- Dedupe: duplicate detected; same key from different senders is not a
  duplicate; expired TTL entry treated as new; Bloom fast path skips
  exact lookups for definitely-new keys.
- Rate limiter: burst allowed, then limited, refills over time.
- Service: accept → retry returns `duplicate` and stores once; bad
  signature/unknown sender → 401, nothing stored; oversized → 413;
  over quota → 429.
- Processing: success path; poison event exhausts retries → DLQ with
  attempt count + last error; flaky handler succeeds on retry;
  backoff sequence 1,2,4,… capped at 300 s.

Measured on this machine (single process, `prototype/benchmark.py`,
run twice): 24,000 requests (20,000 unique + 4,000 duplicate retries,
each with real HMAC sign/verify + dedupe + log append) in ~0.35 s
≈ **66,000–71,000 req/s** across runs; duplicates stored exactly once (log = 20,000);
exact dedupe lookups = 4,000 (only the retries — Bloom fast path
absorbed all new events); Bloom measured false-positive rate **1.02%**
at capacity 100k vs 1% target, 117 KiB memory, k = 7. Honest scope:
this proves logic correctness and low CPU cost, not production
capacity — production is bounded by durable-log quorum writes and
network. Still, the design target (~5,800 req/s avg) sits an order of
magnitude below this single-process figure.

Production testing beyond the prototype: load test at 3–5× peak with
retry storms; chaos drills (kill consumers, kill a broker, kill an
ingestion node mid-request) verifying zero acked loss; dedupe-window
contract tests; replay-from-archive drills; HMAC rotation game-day.

### Proven patterns this design builds on (not invented here)
- **Log-first ingestion / ack-after-durable-write:** the standard
  Kafka producer pattern — `acks=all` + `min.insync.replicas` is
  Kafka's documented durability configuration; consumers resume from
  committed offsets after crashes.
- **Idempotency keys:** the pattern popularised by Stripe's API
  (client-supplied key, server dedupes retries, same result returned);
  also Kafka's idempotent producer (`enable.idempotence`) at the
  broker level.
- **HMAC webhook signatures with timestamp:** Stripe/GitHub webhook
  signing scheme (`timestamp.payload`, tolerance window, constant-time
  compare) — adopted, not reinvented.
- **Bloom filters:** Bloom (1970); sizing formulas and double hashing
  (Kirsch & Mitzenmacher, 2006) are textbook results, verified
  empirically in the prototype above.
- **Token bucket / GCRA:** classic traffic-shaping algorithms used by
  API gateways (e.g. Stripe's rate limiters) for burst-tolerant caps.
- **DLQ + exponential backoff with jitter:** standard queue practice
  (SQS DLQ, AWS Architecture Blog "exponential backoff and jitter").

## 13. What I would build first (MVP order)

1. Ingestion endpoint + HMAC + log append + ack semantics.
2. Dedupe (exact store first; Bloom tier when key count demands it).
3. One consumer with idempotent upsert + DLQ.
4. Archive + replay tool.
5. Per-sender quotas, dashboards, alerts.

## 14. Consumer contract, schema evolution, lifecycle, multi-region
- **Consumer contract:** idempotent upsert on `event_id`; commit offset
  only after sink write; replay must be safe (tested: replaying log
  twice applies each event once, prototype/integration.py).
- **Schema evolution:** backward-compatible only — no removed/renamed
  fields, no type changes, new fields optional with defaults; registry
  rejects breaking changes (schema_compatible, tested).
- **Memory lifecycle:** rotating Bloom generations + batched TTL sweep
  of exact store (prototype/lifecycle.py); memory O(window), tested
  bounded under 10x capacity inserts.
- **Secret rotation:** accept old+new during window, then revoke old;
  401-spike alert catches broken senders. Authenticated-but-malicious
  sender: per-sender quota + payload caps + quarantine partition.
- **Multi-region:** active-passive first (async log replication, DNS
  failover, RPO = replication lag); active-active only with regional
  dedupe ownership by sender hash to avoid split-brain duplicates.
- **Cost/ops:** see COST-OPS.md (~$1.8k-5.7k/mo, assumptions stated).
- **Integration contract tests:** fake Kafka (quorum-ack refusal below
  min ISR, offset resume, rebalance assignment) + fake Redis (atomic
  SET NX PX, Lua-equivalent bucket) in prototype/test_integration.py.
  These test our usage of contracts, not vendor behaviour.
