# 00 — Framing

Before we write a single line of code, set the vocabulary straight. Four common sentences about job queues are slightly off in ways that matter later.

## "Is this a Celery clone?"

Almost — not quite. **Celery** is a Python library. You write:

```python
@task
def send_email(user_id):
    ...

send_email.delay(42)          # enqueue
```

Celery's job is to take that `delay()` call, turn it into a message, and stuff the message into a **broker** — almost always Redis or RabbitMQ. Separately, a Celery **worker** process reads the broker and calls `send_email(42)`.

So Celery itself is three things:

1. A **task framework** — `@task`, `.delay()`, `.apply_async()`. The user-facing API.
2. A **broker client** — code that talks to the broker (Redis, RabbitMQ, SQS, and — this matters — **the SQL database**, via `broker_url="sqla+..."` or `"db+..."`).
3. A **worker runtime** — the process that runs the tasks.

What we are building in this lab is **the broker** — plus a minimal worker runtime. We are *not* building the `@task` decorator or the `.delay()` call convention. A user of our system calls `await enqueue(session, "send_email", {"user_id": 42})` — no decorator magic.

The precise name for what we are building is a **job queue**. Call it "Celery clone" in conversation if you like, but hold the distinction in your head: when you later switch to actual Celery, you will configure its broker to be Redis — and Redis plays the role that our `jobs` table plays here.

## "This shows why message brokers exist"

Only half true, and the half that's false is the more interesting one.

The old story — repeated in countless blog posts — is: "SQL databases can't be used as queues because they don't scale." That story is a decade out of date. PostgreSQL shipped `SELECT ... FOR UPDATE SKIP LOCKED` in version 9.5 (2016). With that single feature, Postgres can comfortably handle thousands of job claims per second. Production systems that use Postgres-as-queue today include:

- **SolidQueue** — the default in Ruby on Rails 8, shipped 2024.
- **Oban** — the dominant job queue in the Elixir/Phoenix ecosystem.
- **GoodJob** — popular Rails queue.
- **River** — a modern Go queue.
- **pg-boss** — the standard Node.js option.
- **Sidekiq Pro** — added a SQL backend recently.

So brokers exist not because databases *can't* do this, but because at specific operating points brokers do it *more efficiently*:

- **Below ~5k jobs/sec**: a database is almost always the right choice. One fewer system to operate; the enqueue happens in the same transaction as the business data it was triggered by (you can't enqueue the welcome-email job and then crash before the user row was written — they commit together or not at all).
- **Above ~50k jobs/sec**: the database becomes the bottleneck. B-tree write amplification, WAL throughput, vacuum overhead, lock contention. Dedicated brokers use log-structured storage and avoid all of that. Kafka is the extreme of this.
- **Strict delivery semantics** — exactly-once, FIFO-per-key, ordered partitions — have purpose-built machinery in brokers that would be expensive to build on top of a SQL table.

The right mental sentence is: *"Brokers exist because at certain operating points they're more efficient, not because databases fundamentally cannot queue."*

## "Visibility timeout"

That phrase comes from **Amazon SQS**. Its meaning is: "When a worker picks up a message, the message becomes invisible to other workers for N seconds. If the original worker doesn't delete it within N seconds, it reappears and any worker can pick it up again."

Same idea in the Postgres literature goes by **lease**, **lock expiry**, or sometimes **ack deadline** (Google Pub/Sub). All four words describe the same mechanism: a time-bounded claim. If the claimer doesn't finish in time, the claim expires and someone else can take the work.

In this lab's code we use the word **lease**. In docs we mention "visibility timeout" next to it so the SQS vocabulary is not a surprise when you encounter it.

## "Simulate worker crashes"

Do not frame crashes as special cases. In a distributed system (and a web backend with a worker pool *is* a distributed system, even on one machine) crashes are not an edge case — they are the expected case over any long enough time window. Kubernetes evicts pods. The Linux OOM-killer picks a process. A power strip gets unplugged. A deploy kills everything in under a second.

So the engineering question is never *"what if a worker crashes?"*. The question is *"what invariants does the system preserve when a worker crashes?"*.

The invariant we commit to in this lab:

> **No pending job is ever lost. No `running` job stays stuck forever. Every job either reaches `succeeded` or `dead` — eventually.**

The simulated-crash scenarios in [11_heartbeats_vs_leases.md](11_heartbeats_vs_leases.md) and [docs/testing.md](testing.md) are the proof.
