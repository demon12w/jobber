# 13 — Delivery semantics

The three canonical delivery guarantees. Knowing which one a given system provides is important. Knowing what the words actually mean is *more* important.

## The three semantics

### At-most-once

Every job runs zero or one times. Jobs can be **lost** — e.g., a worker claimed and deleted the message, then crashed before running.

- **Pro:** simple — no retry logic needed, no duplicate handling.
- **Con:** work can be silently dropped.
- **When OK:** metrics that are statistically averaged ("record a datapoint somewhere"). When losing a few samples is fine.

### At-least-once — **what we have**

Every job runs **one or more times**. Jobs can be **duplicated** — e.g., a worker completed the handler but the network dropped before it could mark the job succeeded, and the reaper requeued. Handlers must be idempotent to survive this.

- **Pro:** no work is ever lost.
- **Con:** handlers have to be designed for duplicates (see [09_idempotency.md](09_idempotency.md)).
- **When OK:** anywhere a side effect either is idempotent or can be made idempotent via keys/dedup tables.

### Exactly-once

Every job runs exactly one time. Zero losses, zero duplicates.

- **Sounds ideal.**
- **Is fundamentally impossible in a distributed system.** See the "Two Generals' Problem" below. Practical systems approximate it.

## Why exactly-once is impossible

The classic thought experiment: **the Two Generals' Problem.**

Two generals on opposite sides of a valley want to attack simultaneously. They communicate via messengers who cross the valley but may be captured. How many acknowledgments does it take before both generals are *certain* the other will attack at the same moment?

Answer: no finite number. If General A sends "attack at dawn," he needs General B's ack to know B received it. B sends the ack. But B doesn't know A received the ack. A sends an ack-of-ack. B doesn't know A got the ack-of-ack. And so on. **There is no protocol that gives both sides certainty.**

Apply this to job queues. A worker ran the handler's side effect (charged the card, sent the email). The worker is about to update the DB row to `succeeded`. The update request never arrives — network failed, worker crashed, whatever. The DB does not know whether the side effect happened. It must make a choice:

- **Assume it happened.** Don't retry. If the side effect didn't actually happen, the work is **lost**. That's at-most-once.
- **Assume it didn't happen.** Retry. If the side effect did happen, it's now done **twice**. That's at-least-once.

There is no "always correct" third option. The queue cannot get ground truth about whether the handler's side effect succeeded without itself being the source of truth for the side effect — which it isn't, for side effects outside the DB.

## What "exactly-once" means when someone claims it

### Kafka's "exactly-once"

Kafka's Exactly-Once Semantics (EOS, from version 0.11, 2017) is a real thing, but it's narrower than it sounds. Specifically:

- Within a single Kafka cluster,
- using transactional producers,
- with consumer groups,
- Kafka guarantees that **Kafka-internal operations** happen exactly once.

"Kafka-internal operations" means: messages written to Kafka, offsets committed for the consumer group, etc. If your consumer *only* reads from Kafka, does some computation, and writes the result *back to Kafka*, Kafka EOS applies end-to-end.

What it does **not** do: make the consumer's side-effects on non-Kafka systems exactly-once. If your consumer reads from Kafka and calls Stripe, Kafka cannot guarantee Stripe is called exactly once — that's a two-party problem between your consumer and Stripe, governed by the Two Generals Problem.

So "Kafka's exactly-once" = exactly-once within Kafka's universe. Very useful in stream processing (Kafka → Kafka pipelines). Not a marketing word we can apply to arbitrary side effects.

### SQS's "exactly-once" (FIFO queues)

SQS FIFO queues advertise "exactly-once processing," but again with caveats. AWS's docs are careful: FIFO queues dedupe messages with the same `MessageDeduplicationId` for a 5-minute window, and within that window each message is delivered exactly once. Beyond the window, you can get duplicates.

Also: "delivered exactly once" and "processed exactly once" are not the same thing. If the consumer crashes between receiving and acknowledging, SQS will redeliver. To get true once-processed semantics, the consumer must still be idempotent — which means you're back to at-least-once + idempotency.

### Stripe's API

Stripe's idempotency keys are a good model of what "practical exactly-once" looks like. You send a request with `Idempotency-Key: abc`. Stripe records the result. If you send the same key again within 24 hours, Stripe replays the recorded result without doing the underlying work. From your perspective, the charge happened exactly once even though you retried three times.

The machinery: **at-least-once delivery by the caller + dedup at the callee**. That's the structure of practical exactly-once.

## This lab's semantics

We provide **at-least-once delivery**. Specifically:

- Every job that is successfully enqueued (committed to the DB) will be executed **at least once**.
- A job can be executed more than once under the crash scenarios described in [07_worker_crashes.md](07_worker_crashes.md) and [06_leases_and_visibility_timeout.md](06_leases_and_visibility_timeout.md).
- Handlers are responsible for being idempotent ([09_idempotency.md](09_idempotency.md)).

This is the same semantics as Celery, Sidekiq, SQS (standard), RabbitMQ (default settings), and most production job queues. It is the right default.

## Practical advice

1. **Design every handler to be idempotent.** Always. Even if the handler is naturally idempotent today, future you will add a side effect that isn't.
2. **Use downstream idempotency keys everywhere they're available.** Stripe, Segment, SendGrid, most cloud APIs. Pass your `job_id` as the idempotency key.
3. **Treat "exactly-once" as a marketing word** unless someone names exactly the piece of the system that delivers it (and even then, check whether it applies to your side effects).
4. **Monitor duplicate detection.** If your dedup table shows lots of "already processed" hits, you have flakiness somewhere — not wrong, but worth investigating.

## Further reading

- Jay Kreps, [Exactly-Once Support in Apache Kafka](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/) — careful, honest writeup by one of Kafka's creators.
- [You Cannot Have Exactly-Once Delivery, Tyler Treat](https://bravenewgeek.com/you-cannot-have-exactly-once-delivery/) — great short read.
- The [Two Generals' Problem on Wikipedia](https://en.wikipedia.org/wiki/Two_Generals%27_Problem) — the canonical impossibility result.

## Code pointer

Not applicable — this doc is about semantics, not a specific piece of code. The semantics are implemented collectively by every piece of the lab.
