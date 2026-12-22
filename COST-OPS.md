# Cost & ops estimate — Option 2 (1 TB/day)

Order-of-magnitude only. Assumptions stated so an evaluator can
re-price with their cloud/region; these are not vendor quotes.

## Assumptions
1 TB/day raw, 2 KB avg payload (~5,800 req/s avg, 3–5× peak),
7-day log retention, 30-day compressed archive (~5–10× zstd ⇒
3–6 TB), replication factor 3, single region, managed Kafka or
3–6 broker VMs.

## Monthly estimate (USD, range)
| Item | Basis | $/mo |
|---|---|---|
| Log brokers / managed Kafka | 11.6 MB/s in, ×3 replication, 7 d ≈ 21 TB disk | 800–2,500 |
| Ingestion + processors | stateless, ~6–12 small instances at peak | 300–900 |
| Object storage archive | 3–6 TB + requests | 70–150 |
| Exact dedupe store | sharded, TTL 7 d, hot subset in RAM | 200–600 |
| Metadata DB | small, indexes only | 100–300 |
| Cross-AZ traffic | replication + consumers, biggest surprise item | 200–800 |
| Observability/logs | sampled traces, metrics | 100–400 |
| **Total** | | **~1,800–5,700/mo** |

Per-GB: ~$0.06–0.19 per GB ingested. Sensitivity: payload size
barely moves cost (bytes dominate); retention and replication move
it linearly; cross-AZ is the item teams under-budget. At 10×,
archive/compression and regional cells dominate, not ingestion CPU
(prototype logic runs ~60k req/s single-process vs 5.8k target).

## Ops burden (honest)
Managed Kafka: ~0.2 FTE on-call share. Self-hosted: add broker
upgrades, rebalance, disk replacement — budget 0.5 FTE and do not
self-host unless the team already runs Kafka. Runbooks needed:
consumer-lag alert, DLQ replay, secret rotation, sender quota
change, archive restore drill (quarterly).
