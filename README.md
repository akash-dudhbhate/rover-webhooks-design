# Rover Challenge — 1 TB/Day Webhooks

[![Tests](https://github.com/akash-dudhbhate/rover-webhooks-design/actions/workflows/tests.yml/badge.svg)](https://github.com/akash-dudhbhate/rover-webhooks-design/actions/workflows/tests.yml)

**Ack only after the event is durably in the log — a downstream
crash becomes disk backlog, not data loss. Dedupe is tiered
(Bloom → exact store → unique index), delivery at-least-once with
idempotent consumers: effectively-once, stated honestly.**

```mermaid
flowchart LR
    S[Senders] --> GW[Gateway<br/>TLS · size cap · per-sender limit]
    GW --> ING[Ingestion<br/>verify HMAC · assign ingest_id]
    ING -->|acks=all, ack after quorum write| LOG[(Durable log<br/>Kafka, partitioned by sender)]
    LOG --> PROC[Processors<br/>tiered dedupe · route]
    PROC --> DOWN[Consumers<br/>detection · indexing · alerts]
    LOG --> ARC[(Object archive<br/>zstd, date/sender)]
    PROC --> DLQ[DLQ + replay]
    ARC -.->|replay by sender/time| PROC
```

> **See it in 10 seconds:** `cd prototype && python3 demo.py`
> **Proof, one command:** `cd prototype && python3 -m unittest`
> → **53,833 tests pass** (stdlib only; runtime is machine-dependent). Benchmark: 24,000
> requests with retries → exactly 20,000 stored, duplicates once.
> This is Rover's ingestion problem in miniature: high-volume
> events, dedupe, durability, replay.

By Akash Dudhbhate. Main pick: **Option 2 — 1 TB/Day Webhooks**
(`DESIGN.md`). Options 1, 3 and 4 are also built completely, each
with a tested prototype.

## AI chat history (as requested)

- [**`ai-chat-history.html`**](ai-chat-history.html) — verbatim
  challenge-related AI chat history, 22 December 2026
  02:52:41–05:31:27 UTC (59 messages; unrelated personal topics
  omitted, as stated in the file).
- [**`AI-HISTORY-SUPPLEMENT.md`**](AI-HISTORY-SUPPLEMENT.md) — clearly
  labelled **summary** (not a verbatim transcript) of the
  challenge-related AI-assisted work after that cutoff, through
  25 December 2026, added after the reviewer flagged the history as
  missing/incomplete.

## Contents

- `DESIGN.md` — main submission: math (11.6 MB/s avg), API
  contract, log-first architecture, tiered dedupe, v2 HMAC binding
  sender + idempotency key + timestamp + body (legacy unbound
  signature rejected), replay defence, failure table, trade-offs.
- `OPTION1-uniqueness.md` — 10 Billion Accounts: normalisation,
  sharding, Bloom fast path, atomic claim, enumeration privacy.
- `OPTION3-rate-limiter.md` — 100M/Min Rate Limiter: token
  bucket / GCRA, leased buckets with bounded-error proof.
- `OPTION4-money-ledger.md` — Cross-Region Money Ledger: double-entry,
  home-region writer, idempotency, hash chain, reconciliation.
- `ai-chat-history.html` + `AI-HISTORY-SUPPLEMENT.md` — AI chat
  history: verbatim export to 22 Dec 05:31 UTC, then a labelled
  summary through 25 Dec 2026 (see section above).
- `APPENDIX-other-options.md` — original short outlines.
- `prototype/` — stdlib-only prototypes + tests + benchmarks.
- `REQUIREMENTS-CHECKLIST.md` — every requirement Dhruv asked for,
  mapped to its evidence, with known negatives stated.
- `AUDIT.md`, `COST-OPS.md`, `WALKTHROUGH.md` — audit checklist,
  cost model, defence Q&A.

## Run

```bash
cd prototype
python3 demo.py                 # 30-second behaviour demo
python3 -m unittest             # 53,833 tests
python3 benchmark.py            # Option 2 ingestion simulation
python3 benchmark_uniqueness.py # Option 1
python3 benchmark_rate_limiter.py # Option 3
python3 benchmark_ledger.py       # Option 4
```

## Measured (single process, 22 Dec 2026 — historical)

- 53,816 tests passed then (historical, 22 Dec; current suite is
  53,833, above). Each option individually >10,000 generated
  property/fuzz tests (seeded, each its own unittest method):
  Option 1 uniqueness 10,501, Option 2 ingestion 10,800,
  Option 3 rate limiter 10,801, Option 4 ledger 10,600 —
  plus 11,114 earlier hand-written/generated tests.
- Option 2: 24,000 requests (20,000 unique + 4,000 retries),
  ~59k–70k req/s, stored exactly 20,000; Bloom FP 1.02% vs 1%.
- Option 1: ~100k claims/s; 100 threads, one name → 1 winner.
- Option 3: 0.8M–1.3M checks/s; leased 50 nodes, 1M checks,
  exactly 1,000 central calls, zero overshoot.
- Option 4: ~39k transfers/s logic; 50 concurrent debits vs balance
  for 10 → exactly 10 succeed; tamper breaks hash chain (tested).

Honest reading: these prove the logic is correct and cheap —
**not** production capacity, which is bounded by the durable log
and scales horizontally (see `DESIGN.md`).

## Project

This is the main submission repo; Options 1, 3 and 4 also live in
their own repositories, one design per repo, not all in one —
see [`docs/repo-structure.md`](docs/repo-structure.md).

- Branches: `main` stable/protected, `dev` integration, short-lived
  `feature/*` / `fix/*` / `docs/*` via PR — [`docs/branching-and-releases.md`](docs/branching-and-releases.md)
- Tracking: GitHub Projects board, labels, milestones, issue and
  comment conventions — [`docs/project-board.md`](docs/project-board.md)
- Docs index: [`docs/README.md`](docs/README.md) ·
  Roadmap: [`docs/roadmap.md`](docs/roadmap.md) ·
  Changelog: [`CHANGELOG.md`](CHANGELOG.md)
- Contributing: [`CONTRIBUTING.md`](CONTRIBUTING.md) ·
  Security: [`SECURITY.md`](SECURITY.md) ·
  Conduct: [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md)

## License

[MIT](LICENSE) © 2026 Akash Dudhbhate.
