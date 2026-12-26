# 1 TB/Day Webhooks

[![Tests](https://github.com/akash-dudhbhate/rover-webhooks-design/actions/workflows/tests.yml/badge.svg)](https://github.com/akash-dudhbhate/rover-webhooks-design/actions/workflows/tests.yml)

A simple design for receiving a very large number of webhook events
without losing accepted events or processing the same event twice.

By **Akash Dudhbhate**. This is Option 2 of the Rover system-design
challenge. The full design is in [`DESIGN.md`](DESIGN.md).

## The problem

Senders can retry the same webhook many times. Downstream services can
crash or become slow. The system must still:

- accept events quickly;
- not lose an event after telling the sender it was accepted;
- ignore duplicate retries;
- reject fake, old, oversized or abusive requests;
- replay events after a downstream failure.

## How it works

```text
Sender
  -> Gateway: TLS, 1 MB payload limit, per-sender rate limit
  -> Ingestion: verify HMAC signature and timestamp
  -> Kafka/Redpanda: durable log, partitioned by sender
  -> Processor: deduplicate, validate and route
  -> Consumers: detection, indexing and alerts

Raw payloads are archived in object storage.
Failed events go to a dead-letter queue for replay.
```

The sender receives `202 Accepted` only after Kafka confirms the
durable write. Processing happens later, so a downstream crash creates
a backlog instead of data loss.

Duplicates are identified by:

```text
(sender_id, idempotency_key)
```

Delivery is **at-least-once**. Consumers must be idempotent, which
gives an effectively-once result. This design does not claim impossible
end-to-end exactly-once delivery.

## Technology choices

| Technology | Used? | Purpose |
|---|---:|---|
| Kafka/Redpanda | Design yes; prototype simulated | Durable queue/log, replay, ordering by sender partition |
| HMAC-SHA256 signature | Yes | Verify sender, body, timestamp and idempotency key |
| TLS | Design yes | Encrypt traffic between sender and gateway |
| Payload size limit | Yes | Maximum 1 MB; larger payloads return `413` |
| Rate limiting/throttling | Yes | Per-sender token bucket; excess returns `429` |
| Redis | No, not as the queue | Optional dedupe/rate-limit store only; prototype simulates Redis behaviour |
| Cassandra | Not currently used | Possible future metadata store; see below |
| Snowflake ID | Not currently used | Good future choice for `ingest_id`; see below |
| Server-Sent Events | No | Useful for a live dashboard, not for durable webhook ingestion |

## Should Cassandra be used?

Cassandra could be a good choice for **event metadata** at very large
scale because it handles write-heavy, partitioned data and can expire
old rows with TTL. For example, metadata could be partitioned by sender
and day.

It should not replace Kafka as the webhook queue, and raw payloads
should stay in object storage. Cassandra also adds operational
complexity, hot-partition risk, tombstone/compaction concerns, and
expensive lightweight transactions if strong compare-and-set behaviour
is required for every event.

Current decision: keep the design storage-neutral — partitioned
metadata, object storage for payloads, and a RocksDB-style exact dedupe
store. Choose Cassandra only if multi-region write availability and
known partition-key queries justify operating it.

## Should Snowflake ID be used?

Yes, Snowflake-style IDs would be a sensible production choice for
`ingest_id`: they are unique across ingestion nodes, roughly
time-ordered, and do not need a central database sequence.

The prototype currently uses a simple sequential integer. A production
Snowflake generator must assign unique worker IDs and handle clock
rollback safely. Snowflake ID would identify one ingestion attempt; it
must not replace `(sender_id, idempotency_key)` as the deduplication
identity, because every retry needs to map to the same event.

## AI chat history

- [`ai-chat-history.html`](ai-chat-history.html) — verbatim
  challenge-related AI chat history for 22 December 2026,
  02:52:41–05:31:27 UTC.
- [`AI-HISTORY-SUPPLEMENT.md`](AI-HISTORY-SUPPLEMENT.md) — clearly
  labelled summary of later challenge-related AI-assisted work through
  25 December 2026. It is not a verbatim transcript.

## Run the prototype

```bash
cd prototype
python3 demo.py
python3 -m unittest
python3 benchmark.py
```

The prototype uses only the Python standard library. The current local
suite has **53,867 tests**. Most large test counts are seeded generated
variations, not that many separate hand-written scenarios.

## Important files

- [`DESIGN.md`](DESIGN.md) — complete system design and trade-offs.
- [`REQUIREMENTS-CHECKLIST.md`](REQUIREMENTS-CHECKLIST.md) — requirement
  evidence and known limitations.
- [`WALKTHROUGH.md`](WALKTHROUGH.md) — interview/walkthrough questions.
- [`COST-OPS.md`](COST-OPS.md) — cost and operations notes.
- [`prototype/`](prototype/) — prototype, tests and benchmarks.

## Honest limitations

- Real Kafka, Redis, Cassandra and TLS infrastructure are not run in
  the prototype.
- Kafka and Redis behaviour is simulated locally.
- Production capacity is not proven by the single-process tests.
- The deduplication guarantee has a documented time window.

## Other options

Options 1, 3 and 4 also have separate repositories:

- [10 Billion Accounts](https://github.com/akash-dudhbhate/rover-uniqueness-design)
- [100M/Min Rate Limiter](https://github.com/akash-dudhbhate/rover-rate-limiter-design)
- [Cross-Region Money Ledger](https://github.com/akash-dudhbhate/rover-money-ledger-design)

## License

[MIT](LICENSE) © 2026 Akash Dudhbhate.
