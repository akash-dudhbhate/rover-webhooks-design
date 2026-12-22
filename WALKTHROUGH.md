# Walkthrough prep — decisions I must defend unaided

1. **Why ack after log, not after processing?** Sender latency must
   not depend on downstream health; 6 h outage = 250 GB backlog on
   disk, not lost data. No ack before durable write = no silent loss.
2. **Why effectively-once, not exactly-once?** End-to-end exactly-once
   across sender retries + crashes is not honestly claimable;
   at-least-once + idempotent consumer upsert gives the same outcome.
3. **Dedupe math:** 5,800/s × 7 d ≈ 3.5B keys; Bloom ~1.2 B/key
   fast-path, exact store only on "maybe", unique index backstop.
   Rotating generations (prototype/lifecycle.py) bound memory.
4. **Bloom false positive?** Only costs an exact lookup, never a
   dropped event. False negatives are impossible by construction.
5. **Partition by sender:** retries land on same partition, dedupe
   stays local, per-sender ordering + fairness, noisy sender isolated.
6. **Replay within HMAC window?** Same idempotency key ⇒ dedupe
   absorbs it. Outside ±300 s ⇒ 401.
7. **What breaks first at 10×?** Dedupe exact store + cross-AZ cost,
   not ingestion CPU. Fix: shard by hash(sender), binary encoding,
   regional cells.
8. **Decisions I would revisit:** managed vs self-hosted Kafka
   (team skill decides); dedupe-before-ack if duplicate log volume
   hurts; payload-hash fallback only time-boxed (false-positive risk
   on legit identical events).
9. **What prototype does NOT prove:** real Kafka rebalance/compaction,
   Redis failover, production capacity. Fake adapters test contract
   usage (quorum ack refusal, offset resume, atomic bucket), not vendors.
