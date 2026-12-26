# Rover AI Chat History — Supplement (22–26 December 2026)

> **This is a summary log, not a verbatim transcript.** It accompanies
> [`ai-chat-history.html`](ai-chat-history.html) and must be read with it.
> Nothing in this file is presented as a word-for-word chat export.

## Coverage, stated exactly

- [`ai-chat-history.html`](ai-chat-history.html) is the verbatim,
  challenge-related export: 59 messages from **22 December 2026,
  02:52:41 UTC** to **22 December 2026, 05:31:27 UTC**. As its own
  introduction states, unrelated personal topics from the same chat were
  omitted for privacy and file shares are noted in brackets.
- No verbatim export covering the period after 05:31:27 UTC on
  22 December 2026 was available in the local submission files when this
  supplement was prepared on 25 December 2026. Rather than reconstruct
  messages from memory and present them as a transcript, the
  challenge-related work after that cutoff is summarised below.
- This supplement was prepared after Dhruv Chaudhari replied on
  25 December 2026 that the AI history was missing and asked for it to be
  added before messaging him back.

## 22 December 2026 (after the verbatim cutoff)

- Akash chose option 2 of the 4 challenge options: "1 TB/Day Webhooks".
  The reply confirming the choice was sent to Dhruv, who replied "cool".
- With AI assistance (explicitly allowed by the challenge), all 4 options
  were then built as separate public GitHub repositories under
  `akash-dudhbhate`, the main one being `rover-webhooks-design`.
- Test evidence across the 4 repositories at that point: 53,816 tests
  passing in total (historical count; current suite 53,833, see
  25 December below), 10,000+ per repository.
- Honest self-assessment shared with Akash: around 94–95/100, not a
  guaranteed 98 or selection. Weaknesses and limits were stated rather
  than inflated.

## 23 December 2026

- Akash chose the revised submission message that also linked the other
  three bonus repositories.
- The submission was sent that evening in the Wellfound thread
  "Re: Akash and Rover", ahead of the ~9:00 pm IST 24 December deadline.
- Dhruv replied the same evening that it was noted and Rover would go
  through the project and get back in a few days. No interview or decision
  yet at that point.

## 24 December 2026

- No change to the Rover submission is recorded for this date in the
  available records; the submission already sent on 23 December stood.

## 25 December 2026

- Dhruv replied that the AI history was missing and asked for it to be
  added before messaging him back.
- The local history file was checked and found to end at 22 December
  05:31:27 UTC, so this supplement was prepared to cover 22–25 December
  accurately instead of sending the incomplete file as if it were
  complete, and the README was updated to link both files prominently.
- Also on 25 December, with AI assistance, the webhook signature was
  hardened to v2 (HMAC binding sender + idempotency key + timestamp
  + body, length-prefixed; legacy unbound signatures and replay
  under a fresh idempotency key rejected by the service), the docs
  were updated to match the code, and the combined suite stood at
  53,833 tests passing.

## 26 December 2026

- Dhruv invited Akash to book a 15-minute AI-history/design walkthrough.
  Akash chose 5:15–5:30 pm IST on 26 December 2026 and the booking was
  confirmed.
- With AI assistance, the three bonus projects received another attacker
  round, company-style testing documentation, database-speed benchmarks
  and security checks. Each project was updated through a GitHub issue,
  branch, commits, pull request and merge to `main`.
- The main README was simplified and updated with explicit technology
  decisions for Kafka, Redis, Cassandra, Snowflake ID, payload limits,
  HMAC signatures, TLS, throttling/rate limiting and Server-Sent Events.
- Akash asked how the AI history is saved. This supplement was updated
  with the process below instead of reconstructing missing chat messages.

## How the AI history is saved

1. **Verbatim export:** `ai-chat-history.html` stores the exact
   challenge-related messages available for 22 December 2026,
   02:52:41–05:31:27 UTC.
2. **Summary log:** this supplement records later decisions, work,
   evidence and limitations by date. It is never presented as a
   word-for-word transcript.
3. **GitHub evidence:** issues describe the task, branches isolate the
   change, commits show the exact file changes, pull requests show the
   review/merge, and issue comments record test results.
4. **Requirement evidence:** `REQUIREMENTS-CHECKLIST.md` maps each
   requirement to its evidence and known negatives.
5. **Update rule:** after important AI-assisted work, record the date,
   Akash's decision, what AI produced, files changed, tests actually run,
   remaining limitations and the GitHub issue/PR/commit links.

## What AI did and did not do

- AI assisted with design, code, tests, documentation and drafting, as
  the challenge explicitly allowed.
- Decisions — which option to pick, whether to build all four, which
  message version to send, and when to submit — were Akash's.
- No score, interview or selection was guaranteed at any point.
