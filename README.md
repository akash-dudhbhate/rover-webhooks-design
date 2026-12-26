# 1 TB/Day Webhooks

[![Tests](https://github.com/akash-dudhbhate/rover-webhooks-design/actions/workflows/tests.yml/badge.svg)](https://github.com/akash-dudhbhate/rover-webhooks-design/actions/workflows/tests.yml)

A design for receiving ~1 TB of webhook events per day without losing
accepted events or processing the same event twice.

By **Akash Dudhbhate** — Option 2 of the Rover system-design challenge.
Full design: [`DESIGN.md`](DESIGN.md).

## The problem

Senders retry the same webhook many times. Downstream services crash or
slow down. The system must still:

- accept events fast;
- never lose an event after telling the sender it was accepted;
- ignore duplicate retries;
- reject fake, old, oversized or abusive requests;
- replay events after a downstream failure.

## How it works

```text
Sender
  -> Gateway:   TLS, 1 MB payload limit, per-sender rate limit
  -> Ingestion: verify HMAC signature + timestamp
  -> Kafka:     durable log, partitioned by sender
  -> Processor: deduplicate, validate, route
  -> Consumers: detection, indexing, alerts

Raw payloads go to object storage. Failed events go to a
dead-letter queue (DLQ) for replay.
```

Three key decisions:

- The sender gets `202 Accepted` **only after** the event is safely
  written to the log. A downstream crash becomes a disk backlog, not
  lost data.
- Duplicates are detected by `(sender_id, idempotency_key)` — every
  retry maps to the same event.
- Delivery is **at-least-once** + idempotent consumers =
  **effectively-once**. This design does not claim impossible
  end-to-end exactly-once.

## Run the prototype

Needs only Python 3 — no installs, no dependencies.

```bash
cd prototype
python3 demo.py          # short story: accept, dedupe, reject, DLQ
python3 -m unittest      # 53,816 tests, ~25 s
python3 benchmark.py     # load simulation + Bloom filter stats
```

Most of the 53k tests are seeded generated variations of a smaller set
of templates — they prove the logic invariants broadly, not tens of
thousands of hand-written scenarios.

## Tech choices

| Technology | Role |
|---|---|
| Kafka/Redpanda | Durable log, replay, per-sender ordering — simulated in the prototype |
| HMAC-SHA256 | Verifies sender, body, timestamp and idempotency key |
| 1 MB payload limit | Larger requests get `413` |
| Token-bucket rate limit | Abusive senders get `429` |
| Bloom filter + exact store | Dedupe fast path at ~3.5B keys/week scale |
| Redis | Optional dedupe/rate-limit store only — not the queue |
| Object storage | Raw payload archive, source for replay |

## Interview questions, short answers

**Should Cassandra be used?** Maybe for event *metadata* at very large
scale (write-heavy, partitioned, TTL expiry) — but not as the queue, and
only if multi-region writes justify operating it. Current decision:
storage-neutral design. Details in `DESIGN.md`.

**Should Snowflake ID be used?** Yes, a sensible production choice for
`ingest_id` (unique across nodes, time-ordered, no central sequence).
But it must never replace `(sender_id, idempotency_key)` as the dedupe
identity — retries need to map to the same event.

**What does the prototype NOT prove?** Real Kafka behaviour, Redis
failover, production capacity. It is single-process stdlib Python with
an in-memory log standing in for Kafka.

## AI chat history

- [`ai-chat-history.html`](ai-chat-history.html) — verbatim
  challenge-related AI chat history, 22 December 2026,
  02:52:41–05:31:27 UTC.
- [`AI-HISTORY-SUPPLEMENT.md`](AI-HISTORY-SUPPLEMENT.md) — labelled
  summary of later AI-assisted work through 25 December 2026 (not a
  verbatim transcript).

## File map

| File | Contents |
|---|---|
| [`DESIGN.md`](DESIGN.md) | Complete design: math, API contract, dedupe tiers, failure table, trade-offs |
| [`WALKTHROUGH.md`](WALKTHROUGH.md) | The 9 decisions to defend in an interview |
| [`REQUIREMENTS-CHECKLIST.md`](REQUIREMENTS-CHECKLIST.md) | Every requirement mapped to evidence + honest limitations |
| [`AUDIT.md`](AUDIT.md) | Self-audit of claims vs. code |
| [`COST-OPS.md`](COST-OPS.md) | Cost and operations notes |
| [`APPENDIX-other-options.md`](APPENDIX-other-options.md) | Why options 1/3/4 were not picked |
| [`prototype/`](prototype/) | Runnable prototype, tests, benchmark |

## Other options

Options 1, 3 and 4 also have separate repositories:

- [10 Billion Accounts](https://github.com/akash-dudhbhate/rover-uniqueness-design)
- [100M/Min Rate Limiter](https://github.com/akash-dudhbhate/rover-rate-limiter-design)
- [Cross-Region Money Ledger](https://github.com/akash-dudhbhate/rover-money-ledger-design)

## License

[MIT](LICENSE) © 2026 Akash Dudhbhate.
