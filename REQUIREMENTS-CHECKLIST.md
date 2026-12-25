# Rover challenge — requirement-by-requirement checklist

Source: Dhruv Chaudhari's Wellfound message, 21 December 2026 21:00 IST.
Re-verified neutrally 25 December 2026 against the live public repos and
the local submission files. Nothing here is claimed beyond evidence.

## Dhruv's exact requirements

| # | Requirement (Dhruv's words, paraphrased only for brevity) | Status | Evidence |
|---|---|---|---|
| 1 | Pick **one** of the 4 system-design challenges | ✅ Done | Option 2 — 1 TB/Day Webhooks, picked 22 Dec; reply sent, Dhruv replied "cool" |
| 2 | Reply saying whether you are in, and which problem you picked | ✅ Done | Sent 22 Dec 09:24 IST in the Wellfound thread |
| 3 | Design document in **Markdown** | ✅ Done | `DESIGN.md` (516 lines) in this repo: math, API contract, log-first architecture, tiered dedupe, HMAC v2, failure table, trade-offs |
| 4 | **Complete AI chat history in HTML** inside a repository | ⚠️ Fixed locally, push pending | `ai-chat-history.html` (59 verbatim messages, 22 Dec 02:52–05:31 UTC) was in the repo from the start but was buried mid-README, absent from the Contents list, and ended 22 Dec — which is why it read as missing. Now: linked prominently at the top of README, coverage stated exactly in both files, and `AI-HISTORY-SUPPLEMENT.md` (labelled summary, not a fabricated transcript) covers 22–25 Dec |
| 5 | Deadline: within **72 hours** (by ~24 Dec 21:00 IST) | ✅ Done | Submitted 23 Dec 20:34 IST, ahead of deadline |
| 6 | AI tools allowed | ✅ Disclosed | AI assistance stated in README, history files and submission message; no pretence of unaided work |
| 7 | If selected: virtual walkthrough of the AI history | ⏳ Awaiting Dhruv | Walkthrough prep exists (`WALKTHROUGH.md`); decisions and trade-offs are documented for defence |
| 8 | 25 Dec follow-up: "AI history is missing, please add them and message me back" | ⚠️ Add done locally; message-back pending push | History + supplement linked at README top; message to Dhruv must go only after the push is verified live, with deep links |

## Option 2 problem requirements

| Requirement | Where answered |
|---|---|
| Catch 1 TB/day of incoming event pings | `DESIGN.md` §2 math (11.6 MB/s avg, 3–5× peak), §3 log-first ingestion, ack only after durable quorum write |
| Ignore duplicate retries, never process twice | Tiered dedupe (Bloom → exact store TTL → unique index), sender idempotency key preferred, at-least-once + idempotent consumers = effectively-once, stated honestly |
| Save everything safely even if downstream crashes | Durable log absorbs outage as disk backlog; consumers resume from offsets; DLQ + replay from archive |

## Test evidence (run 25 December 2026, this machine)

- Main repo suite: **53,833 tests, OK** (`cd prototype && python3 -m unittest`)
- Bonus packs: uniqueness **10,549 OK**, rate-limiter **10,862 OK**, ledger **10,645 OK**
- Honest limit: most of the 10k+ per option are seeded generated
  property/fuzz cases from a smaller set of templates (~370 templates
  across the suite). They prove logic invariants broadly, not 10,000
  distinct hand-written scenarios, and not production capacity — the
  prototype is single-process stdlib Python with an in-memory log
  standing in for Kafka/Redpanda. No real Kafka/Redis/DB evidence.

## Known negatives (neutral)

1. The fixes above are **local only** until pushed; the live main repo
   still shows the old README without the supplement, and the three
   bonus repos live have no README at all (design + prototype only).
   Root cause: GitHub App installation lacks write/repository access
   (403). Push must be verified live before messaging Dhruv.
2. AI history after 22 Dec 05:31 UTC is a labelled summary, not a
   verbatim export — stated in both files, never disguised.
3. Building all 4 options goes beyond "pick one"; Option 2 is clearly
   marked as the main submission everywhere to avoid diluting it.
4. No production infra proof; walkthrough defence is the real test.
