# 14 — Where DB queues break

DB-backed job queues scale *much* further than the old folklore suggests — but they do have a ceiling. Understanding where it is helps you avoid the "we need Kafka" knee-jerk and also avoid the "Postgres does everything" overreach.

## Throughput ceiling

Rough order-of-magnitude for a well-tuned PostgreSQL 16 on reasonable hardware (SSD, plenty of RAM, `fsync=on`):

- **1k jobs/sec**: trivially achievable. Any sane configuration.
- **5k jobs/sec**: well within the comfort zone. This is the modal production workload for companies using SolidQueue, GoodJob, Oban.
- **10–20k jobs/sec**: achievable with care. Tune autovacuum, use partial indexes, minimize claim query complexity, keep transactions short.
- **50k jobs/sec**: possible but pushing the limits. At this point you're probably doing partitioning by queue_name, sharding across DB instances, or running a replica for reaper work.
- **100k+ jobs/sec**: you are out of the natural operating range of a DB queue on a single Postgres instance. Brokers exist for this regime.

What becomes the bottleneck past ~10k jobs/sec:

- **Claim index contention.** All workers racing on the same index page for the "next pending job." Even with SKIP LOCKED, the index-tip churn is real.
- **Autovacuum can't keep up.** High churn tables accumulate dead tuples; bloat grows; performance degrades.
- **WAL throughput.** Every state change writes to WAL. On fsync-bound hardware (network storage on cloud), this is often the ceiling.
- **Lock manager overhead.** Lots of `FOR UPDATE` traffic exercises Postgres's internal lock machinery.

## High fanout

A single job that produces **10,000 child jobs** is a fanout workload. Think "email blast" — one "send newsletter" job that enqueues one `send_email` per subscriber. If you have a 1M-subscriber list and run a newsletter daily, that's 1M INSERTs in a short window.

Postgres can absorb bursts of INSERTs. What it handles less gracefully than a broker:

- B-tree index updates on every insert. Millions of inserts = lots of index churn.
- WAL writes for each row.
- Autovacuum working harder to keep up.

Kafka (or Kinesis, or Pulsar) use **log-structured storage** — appending to a log is O(1) with no index reshuffling. For very-high-fanout workloads, brokers are genuinely more efficient.

Mitigation without switching: **batch-enqueue**. Instead of inserting 1M rows one at a time, insert 1,000 batches of 1,000 rows each using multi-value INSERTs or COPY. Postgres's COPY FROM is astonishingly fast. Often this is enough.

## Strict FIFO per key

"Process all jobs for `user_id = 42` in the order they were enqueued, across arbitrarily many workers."

With `SKIP LOCKED`, claim order is **priority DESC, run_at ASC** — but parallel workers can interleave. Worker A claims a user_id=42 job, Worker B claims a later user_id=42 job, and they run concurrently. Order is not preserved.

**Mitigations inside Postgres:**

- Use the `SELECT FOR UPDATE SKIP LOCKED` with a `WHERE` that references the key — keep user_id=42's work on a single queue_name, run only one worker against that queue. Scales poorly (you trade throughput for order).
- Use an advisory lock on `user_id`: a worker trying to claim user_id=42's job attempts `pg_try_advisory_xact_lock(42)` first. If already held, skip. Complex to get right.
- Use a lock-row pattern: a `per_user_locks` table with one row per active user. Claim the row; claim the job; release on completion. Works, extra machinery.

**Kafka's answer:** partition by key. Messages with `key=42` always go to the same partition, and each partition has exactly one active consumer in the consumer group. Order-per-key is preserved by construction. This is Kafka's strongest feature for stream processing.

## Cross-datacenter replication

Postgres's built-in logical replication can do this, but:

- Operational complexity (publication/subscription management, conflict detection).
- Single writer per partition — cross-DC active-active is hard.
- WAL replication has higher baseline overhead than broker replication.

Kafka's **MirrorMaker** is purpose-built for cross-DC. Pulsar's **geo-replication** is the same. For workloads that fundamentally need multi-DC queueing, you're in broker territory.

## Exact FIFO *and* high throughput simultaneously

If you need both strict ordering AND thousands of jobs/sec, brokers win. The tradeoffs each pick:

- **Postgres**: throughput OR ordering, one at a time.
- **Kafka**: ordering per-partition + throughput per-partition, scales by adding partitions.
- **RabbitMQ**: limited parallelism per queue; FIFO within a queue but no parallel consumers.

## Very long-running workloads (workflows)

A 30-minute job with branch-per-step, saga compensation, etc., is a **workflow**, not a job. Queues can express "run this function on these inputs." Workflows need more: "run step A; if A returns X, do B1 else B2; retry A+B as a unit; if we're past step C, don't redo A."

Temporal, Airflow, Dagster, and Celery Chains / Canvas solve this. A database queue can host small workflows (chain 2-3 jobs) but past that, reach for a workflow engine.

## When to stay on the DB

Before you reach for Kafka:

- Is your throughput actually >10k jobs/sec, or do you just imagine it is? Measure.
- Can you split the hot queue across `queue_name`s and run separate worker pools?
- Have you tuned autovacuum for the jobs table specifically?
- Is your index correctly covering the claim query?
- Are you doing unnecessary DB roundtrips in the worker (extra SELECTs, status checks)?

Many "we need Kafka" conversations end when someone actually measures Postgres's current behavior and finds the ceiling is 10x further out than assumed.

## When to leave the DB

Concrete signals that it's time to move:

- You're at the right order of magnitude (100k/sec ingest) and Postgres is routinely the bottleneck in your CPU / IO graphs.
- You need strict ordered delivery per key at scale, and your mitigations have become fragile.
- You need cross-datacenter active-active queueing.
- You need exactly-once semantics that match Kafka's internal guarantees for a stream-processing pipeline.
- Your queue workload is actually a stream-processing workload (continuous transformations of a firehose), and the queue model is the wrong abstraction.

The honest conclusion: **DB queues are excellent up to the point where the DB becomes the bottleneck.** For many applications — the large majority — they are enough forever.

## Code pointer

Everything in this lab is the "DB queue" design we've been describing. There's no code for "this is when we move to Kafka" because that's an architectural decision, not a code change.
