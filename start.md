# NARRATE Queue Lab — Master Build Plan (DB-only Background Job System)

> **Audience:** Claude Code executing this plan + NARRATE reading alongside.
> **Goal:** Build a background worker system using **only PostgreSQL** — no Redis, no RabbitMQ, no Celery. The point is to derive the job-queue pattern from first principles so that every abstraction in tools like Celery, Sidekiq, SQS, or pg-boss becomes something you've already re-invented.
> **Format note:** This document contains **no executable code** — per your request. Each phase specifies *what the code must do and why*, and each doc specifies *exactly which concepts to cover in depth and in what order*. Claude Code writes the code; NARRATE reads the docs.

---

## 0. Framing corrections (read first)

Four things in the original framing that, if taken literally, would lead to subtly wrong mental models:

### 0.1 "Celery clone" is slightly off

Celery is a **Python task framework** — the user-facing library that lets you write `@task def send_email(...)` and call `send_email.delay(...)`. The actual queueing is done by a **broker** (usually Redis or RabbitMQ). What you're building is the **broker + worker pool** — not Celery itself. This distinction matters because when you later read Celery's docs, you'll see it supports multiple broker backends — the thing you're replacing is the broker, and you'll see that Celery's `"sqlalchemy"` and `"django_db"` broker options are exactly the category of thing this lab teaches. Call the thing you're building a **job queue**, and reserve "Celery clone" for conversational shorthand.

### 0.2 "Shows why message brokers exist" — partially

A common story is "DB queues don't scale, that's why brokers exist." This story is **stale**. Modern Postgres with `SELECT FOR UPDATE SKIP LOCKED` (added in 9.5, 2016) handles thousands of jobs/second comfortably. Production systems that use DB-only queues today include GitHub (historical), Shopify's SolidQueue, Ruby's GoodJob, Elixir's Oban, Go's River, Node's pg-boss. The accurate story is:

- For **low-to-moderate throughput** (< ~5k jobs/sec), DB queues are often the **right** choice — one fewer system to operate, durability by default, transactional enqueue (you can enqueue a job atomically with the DB write that triggered it).
- For **very high throughput** (> ~50k jobs/sec), dedicated brokers (Kafka, RabbitMQ, SQS) amortize better because they don't pay B-tree write costs, they use log-structured storage, and they replicate differently.
- For **strict delivery semantics** (exactly-once, FIFO-per-key), brokers have purpose-built machinery.

So the doc framing should be: "brokers exist because at certain operating points they're more efficient — not because databases fundamentally cannot do this." This is the nuanced take and it's the one that holds up when you read the actual engineering blog posts.

### 0.3 "Visibility timeout" is SQS vocabulary

That phrase comes from Amazon SQS. In the Postgres-queue literature it's called a **lease** or **lock expiry**. Same concept: "I've claimed this job; if I don't finish within T seconds, assume I crashed and let someone else claim it." We use **lease** as the primary term in code, and explain the vocabulary in the doc.

### 0.4 "Simulate worker crashes" — frame it correctly

You cannot *avoid* worker crashes in a distributed system. The design question is not "what if a worker crashes" but "what invariants does the system preserve when (not if) a worker crashes mid-job." Simulated crashes are a **proof instrument**, not a special case. Keep this framing in mind: the system must survive any subset of workers dying at any instant without losing work and without double-running non-idempotent work. The simulation is how you prove it.

---

## 1. The concept primer

Read this before building. If you already know it, skim for the vocabulary.

### 1.1 What problem a job queue solves

A web server receives a request like `POST /signup`. The request handler needs to:
1. Create the user row.
2. Send a welcome email.
3. Provision a default workspace.
4. Enqueue that user for a daily digest job.
5. Return `201 Created`.

Doing (2), (3), (4) inline is bad for three reasons:
- **Latency**: the email provider might take 2 seconds; the user waits.
- **Failure coupling**: if the email provider is down, signup fails — even though signup doesn't actually require email to have succeeded.
- **Retry complexity**: if step 3 fails after step 2 succeeded, the request handler has to untangle which of the N side effects actually happened.

The job queue pattern: the request handler does only (1) and (5) synchronously. Steps (2), (3), (4) are *enqueued as jobs*, to be picked up and executed by a separate pool of **worker processes** later. Request latency drops; failures in downstream systems don't fail the user-facing request; retries become localized per job.

### 1.2 The three-actor picture

```
   +-----------+      +----------+      +-----------+
   | PRODUCER  | ---> |  QUEUE   | <--- |  WORKER   |
   | (request  | push | (state)  | pull | (process, |
   |  handler) |      |          |      |  maybe    |
   +-----------+      +----------+      |  many)    |
                                        +-----------+
```

- **Producer**: code that enqueues a job. Usually a web request handler.
- **Queue**: the state store. In our case, a Postgres table named `jobs`.
- **Worker**: a long-lived process that repeatedly asks "is there work?" and, if so, claims and runs it.

The *entire* lab is about the mechanics of the Queue box in the middle — how claims work, what happens on crashes, how retries are scheduled, how you stop jobs from going around forever.

### 1.3 The fundamental tension: poll vs push

Two ways a worker can discover work:

- **Poll**: worker asks "got anything?" on a loop. Simple. Wastes CPU / DB queries when idle. Adds latency equal to the poll interval when busy.
- **Push**: when the queue gets a new job, it tells some worker directly. Lower latency, lower idle waste. Requires the queue to know who's listening.

This is the single most important tradeoff in queueing systems and it shows up everywhere (HTTP polling vs WebSockets, DNS TTL vs push notifications, database replication vs CDC). We start with poll because it's simpler to reason about, and add a push variant (Postgres `LISTEN/NOTIFY`) at the end.

### 1.4 Four concepts that will appear repeatedly

- **Lease (a.k.a. visibility timeout, lock expiry)**: a time-bounded claim on a job. Worker gets N seconds to finish; if it doesn't (because it crashed, or is stuck), the job becomes claimable again.
- **Idempotency**: the property that running the job twice produces the same result as running it once. NARRATE already knows this from the HTTP methods session (PUT is idempotent, POST generally isn't). Here it applies to the *handler function*: if you send the welcome email twice, do you send two emails? In a queue with retries, you cannot avoid a job running twice occasionally — so you design the work to be safe under that.
- **At-least-once delivery**: every job runs *at least* once, possibly more (on retries or crash recovery). This is what DB queues give you without extra machinery.
- **Dead letter queue (DLQ)**: the destination for jobs that have failed repeatedly. They stop being retried and sit somewhere for a human to look at. Prevents a single broken job from being retried forever.

---

## 2. Tech stack

Matching NARRATE's stack, but with no broker library:

| Layer | Choice |
|---|---|
| Python | 3.12+ |
| Web framework | FastAPI (for the submit / admin API only) |
| ORM | SQLAlchemy 2.0 async |
| DB driver | asyncpg |
| DB | PostgreSQL 16 (docker-compose) |
| Migrations | Alembic (async template) |
| Worker | pure `asyncio` (no external worker framework — that's the point) |
| Models | Pydantic v2 for job payload schemas |
| Process supervision | None in lab; `supervisord` or systemd mentioned in docs as the prod answer |

**No Redis. No RabbitMQ. No Celery. No Dramatiq. No RQ.** The whole pedagogical value evaporates if any of these leak in.

---

## 3. Folder structure

```
narrate-queue-lab/
├── README.md
├── docker-compose.yml                 # postgres 16
├── requirements.txt
├── .env.example
├── alembic.ini
├── alembic/versions/
│
├── app/
│   ├── __init__.py
│   ├── config.py
│   │
│   ├── db/
│   │   ├── session.py
│   │   └── base.py
│   │
│   ├── models/
│   │   └── job.py                     # the ONE table that is the whole queue
│   │
│   ├── queue/
│   │   ├── __init__.py
│   │   ├── enqueue.py                 # producer-side API
│   │   ├── claim.py                   # SELECT ... FOR UPDATE SKIP LOCKED
│   │   ├── lease.py                   # lease renewal + reaper
│   │   ├── retry.py                   # backoff strategies
│   │   ├── heartbeat.py               # optional worker-driven liveness
│   │   └── notify.py                  # LISTEN/NOTIFY push variant
│   │
│   ├── handlers/
│   │   ├── __init__.py
│   │   ├── registry.py                # name -> coroutine lookup
│   │   ├── send_email.py              # toy handler (prints, sometimes fails)
│   │   ├── charge_card.py             # toy handler (deliberately non-idempotent)
│   │   ├── crashy.py                  # handler that panics randomly
│   │   └── slow.py                    # handler that sleeps past lease
│   │
│   ├── workers/
│   │   ├── __init__.py
│   │   ├── worker.py                  # the loop: claim -> run -> finish/retry
│   │   └── reaper.py                  # secondary process: requeue dead leases
│   │
│   ├── api/
│   │   ├── __init__.py
│   │   └── submit.py                  # FastAPI app: enqueue + inspect jobs
│   │
│   └── cli.py                         # small CLI: start worker, start reaper, submit test job
│
└── docs/
    ├── 00_framing.md
    ├── 01_why_queues_exist.md
    ├── 02_poll_vs_push.md
    ├── 03_job_state_machine.md
    ├── 04_naive_polling_fails.md
    ├── 05_skip_locked.md                  ← deepest doc; Postgres internals
    ├── 06_leases_and_visibility_timeout.md
    ├── 07_worker_crashes.md
    ├── 08_retries_and_backoff.md          ← deepest doc; jitter math, AWS blog derivation
    ├── 09_idempotency.md
    ├── 10_dead_letter_queue.md
    ├── 11_heartbeats_vs_leases.md
    ├── 12_listen_notify.md
    ├── 13_delivery_semantics.md
    ├── 14_where_db_queues_break.md
    ├── 15_celery_comparison.md
    └── 16_further_reading.md
```

---

## 4. Execution order

1. **Phase 0** — Foundation (config, DB, job model sketch)
2. **Phase 1** — Naive poller (show it working for one worker)
3. **Phase 2** — Race conditions with multiple workers, introduce `SKIP LOCKED`
4. **Phase 3** — Leases (visibility timeout)
5. **Phase 4** — Reaper process (handle dead leases)
6. **Phase 5** — Retries + exponential backoff + jitter
7. **Phase 6** — Dead letter queue
8. **Phase 7** — Heartbeats (alternative to long-lease-only liveness)
9. **Phase 8** — Scheduled jobs (`run_at`)
10. **Phase 9** — Priority
11. **Phase 10** — `LISTEN/NOTIFY` for push-mode wakeups
12. **Phase 11** — Simulated crash harness
13. **Phase 12** — Docs

Each phase runnable and testable before moving on.

---

## Phase 0 — Foundation

### What to build

- `.env.example` with `DATABASE_URL` and worker defaults (lease seconds, poll interval seconds).
- `docker-compose.yml` for Postgres 16.
- `app/config.py` with pydantic-settings: `database_url`, `default_lease_seconds` (e.g., 60), `poll_interval_seconds` (e.g., 1.0), `reaper_interval_seconds` (e.g., 15), `max_attempts_default` (e.g., 5), `backoff_base_seconds` (e.g., 2), `backoff_cap_seconds` (e.g., 3600).
- `app/db/session.py` and `base.py` — the same async-engine + yield-dependency pattern NARRATE has already studied; no changes from prior labs.
- `app/models/job.py` — the core model, described in detail below. Sketch only; Claude Code fills in column types.

### The `jobs` table — what it must contain and why

This single table is the *entire* queue. Specify the following columns and justify each:

- **id** — UUID primary key. Why UUID not serial: so that producers can generate the id client-side before the row is inserted, enabling end-to-end idempotency tokens (mentioned in NARRATE's prior HTTP-semantics session; same pattern).
- **handler_name** — string. The name registered in `handlers/registry.py`. This is how a job knows what to do. We pass the *name*, not a pickled function. Pickled-function queues (Celery's default) have well-known security issues and make refactoring brittle.
- **payload** — JSONB. The input to the handler. Using JSONB (not JSON or text) so the DB can index into it if you ever need to query `WHERE payload->>'user_id' = ...`.
- **state** — enum: `pending`, `running`, `succeeded`, `failed`, `dead`. See Phase 1 for the state machine.
- **attempts** — integer, default 0. Incremented each time the job is claimed for execution.
- **max_attempts** — integer. When `attempts >= max_attempts` and the job fails again, it moves to `dead` rather than being retried.
- **run_at** — timestamptz. The earliest time this job may be claimed. Used for scheduling ("send this email in 1 hour") and for backoff ("try again in 8 seconds"). Default: `now()`.
- **leased_until** — timestamptz, nullable. When a worker claims the job, set to `now() + lease_seconds`. Null when the job is not being executed.
- **leased_by** — text, nullable. Worker id (hostname + pid + random suffix, or just a UUID). Purely informational / for audits — the *claim* is enforced by `leased_until`, not by this.
- **last_error** — text, nullable. Last exception message, for debugging and DLQ review.
- **priority** — small integer, default 0. Higher = runs sooner. Added in Phase 9.
- **queue_name** — text, default `"default"`. Lets you have multiple logical queues on one table ("emails", "reports", "billing") — more on this in Phase 9.
- **created_at / updated_at** — timestamptz.
- **scheduled_for** — nullable timestamptz, distinct from `run_at` — set at enqueue time if the producer specified a delay; kept for audit.

### Required indexes

Call these out explicitly — they are the difference between a queue that works at scale and one that melts:

1. **The claim index** — on `(queue_name, state, run_at)` partial `WHERE state = 'pending'`. This is the hot path of the poller; without a covering index, the `SELECT ... FOR UPDATE SKIP LOCKED` scans the full table and performance collapses at a few thousand rows.
2. **The reaper index** — on `(state, leased_until)` partial `WHERE state = 'running'`. The reaper scans only running jobs whose lease has expired.
3. **Primary key** on `id` (automatic).
4. **Operational index** on `state` alone for dashboards (`SELECT state, count(*) FROM jobs GROUP BY state`).

### What to write in docs/01_why_queues_exist.md

(Write this doc *after* Phase 0 so it has something to point to.)

Required subsections, in order, with required depth:

1. **The synchronous-request problem**, concrete: walk through the `/signup` example from Section 1.1 above with exact numbers (email API = 2000 ms, workspace provision = 800 ms, digest enrollment = 50 ms). Show the user-perceived latency with everything inline vs with jobs.
2. **Three failure modes that jobs solve**: latency coupling, failure coupling, retry complexity. One paragraph each, with a concrete example for each.
3. **What a job IS, formally**: a (handler_name, payload, policy) triple, where policy covers scheduling, retries, and deadlines. The job is *not* the function — it's a pointer to a function plus its inputs plus its policy.
4. **Why not just a cron job or a background thread**: two subsections.
   - Cron: fires on a schedule, can't respond to events, can't handle variable load, has no retry semantics.
   - Background thread: dies with the process, can't survive restarts, doesn't scale past one machine, can't handle sudden bursts without dropping.
5. **Relation to NARRATE's prior work**: explicit callback to the HTTP idempotency study. "A POST that triggers a background job is the classic case where the request must be idempotent at the API layer AND the job handler must be idempotent — two independent safety properties."
6. **Diagram**: ASCII sequence diagram of the three actors (producer, queue, worker), showing the timing of a single job (enqueue at T=0, claim at T=3s, finish at T=8s) and what the request handler returns at T=50ms.

---

## Phase 1 — The naive poller

### What to build

- `app/queue/enqueue.py`: a function `enqueue(handler_name, payload, *, run_at=None, max_attempts=5, queue="default", priority=0) -> uuid`. Inserts one `jobs` row, returns its id. Pure SQL INSERT; no magic.
- `app/handlers/registry.py`: a module-level dict `HANDLERS: dict[str, Callable[[dict], Awaitable[None]]]` and a `@register("name")` decorator that populates it.
- `app/handlers/send_email.py`: a toy handler that prints what it would send and sleeps 200ms. Register it as `"send_email"`.
- `app/workers/worker.py`: the most naive possible worker loop. Pseudocode in plain English (Claude Code implements):
  1. Open a DB session.
  2. `SELECT * FROM jobs WHERE state = 'pending' AND run_at <= now() ORDER BY run_at ASC LIMIT 1`.
  3. If no row: sleep `poll_interval_seconds`, loop.
  4. If row found: `UPDATE jobs SET state = 'running' WHERE id = <id>`.
  5. Look up handler in registry; if missing, mark job `failed` with an error message.
  6. Call handler with payload.
  7. On success: `UPDATE jobs SET state = 'succeeded'`.
  8. On exception: `UPDATE jobs SET state = 'failed', last_error = str(e)`. No retries yet.
  9. Loop.
- `app/api/submit.py`: FastAPI app with `POST /jobs` (enqueue) and `GET /jobs/{id}` (inspect).
- `app/cli.py`: commands `worker` (starts the worker loop), `submit` (enqueues one test job).

### Invariants to enforce in code

- The worker never mutates a job that's not in state `pending` or `running`. Attempts to do so raise.
- The handler is always called inside a try/except; a bare exception never escapes the worker loop.
- The DB session used to claim the job is different from the one used by the handler, so handler exceptions don't roll back the claim. (State this explicitly — it's a subtle bug source.)

### What to write in docs/03_job_state_machine.md

Required subsections:

1. **Why states at all**: contrast with a "just a list of things to do" implementation. States exist because work is *in progress*, *concluded*, or *abandoned* — three distinct operational positions. Without explicit states, you can't answer "how many things are running right now?" without heuristics.
2. **The canonical five states**, with an ASCII diagram:
   ```
         enqueue
            |
            v
       [pending] -- claim --> [running] -- ok      --> [succeeded]
            ^                     |    \
            |                     |     `- exception --> [failed] 
            |                     |                         |
            |                     |                         | attempts < max_attempts
            |                     |                         v
            +----- retry ---------+-----------------------  (reschedule: pending)
                                  |
                                  | lease expired
                                  v
                               (reaper) --> pending
                                  |
                                  | attempts >= max_attempts after failure
                                  v
                               [dead]
   ```
3. **Each transition, exactly who triggers it**:
   - `pending → running`: a worker claiming.
   - `running → succeeded`: the worker after handler returns.
   - `running → failed → pending`: the worker after an exception, if attempts remain.
   - `running → pending`: the *reaper* (not the original worker) after lease expiry.
   - `failed → dead`: the worker, when it would retry but has hit `max_attempts`.
4. **Why "failed" is a transient state, not a terminal one**: failed jobs get rescheduled. `dead` is terminal. Making them distinct helps dashboards ("are we failing a lot?" is different from "have we given up?").
5. **What it looks like in SQL**: example `SELECT state, count(*) FROM jobs GROUP BY state` output for a healthy system (many succeeded, a few running, a few pending, zero dead) and a sick one (running count climbing, dead count growing).
6. **Common bug**: a worker dies *after* calling the handler but *before* updating state to succeeded. Now the job looks like it's still running. This is exactly what leases (Phase 3) fix. Foreshadow the problem here.

---

## Phase 2 — Race conditions, `SKIP LOCKED`

### What to build

- **Demonstrate the bug first.** Before the fix: run two copies of the Phase 1 worker against the same DB. Enqueue 100 jobs. Observe that some jobs are picked up by *both* workers (because step (2) and step (4) of the naive loop aren't atomic).
- **Fix**: replace the claim in `app/queue/claim.py` with a single SQL statement that atomically selects and updates. Pseudocode:
  ```
  UPDATE jobs
  SET state = 'running',
      attempts = attempts + 1,
      leased_until = now() + <lease_seconds>,
      leased_by = <worker_id>,
      updated_at = now()
  WHERE id = (
      SELECT id FROM jobs
      WHERE state = 'pending'
        AND run_at <= now()
        AND queue_name = <queue>
      ORDER BY priority DESC, run_at ASC
      FOR UPDATE SKIP LOCKED
      LIMIT 1
  )
  RETURNING *;
  ```
- The worker loop now uses this single SQL call to claim. If it returns zero rows, poll again after the interval.

### Key decisions to make (and document)

- **Why `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1)`** — the compound form. An attractive-looking alternative is `SELECT ... FOR UPDATE SKIP LOCKED; UPDATE ...` in two statements; that works but requires holding the row lock across a round-trip. The compound form does it in one statement, releasing the lock faster.
- **`ORDER BY priority DESC, run_at ASC`** — deterministic ordering so the planner can use the index.
- **`FOR UPDATE SKIP LOCKED`** — the two critical modifiers. `FOR UPDATE` takes a row-level exclusive lock. `SKIP LOCKED` tells the planner "if any candidate row is locked, silently skip it and try the next." Without `SKIP LOCKED` you get correctness but workers serialize on lock waits.

### What to write in docs/04_naive_polling_fails.md

Required subsections:

1. **The exact race**, with an interleaving diagram:
   ```
   T   Worker A                       Worker B
   ─   ────────                       ────────
   0   SELECT pending LIMIT 1 -> J    
   1                                  SELECT pending LIMIT 1 -> J  (same!)
   2   UPDATE J set state=running
   3                                  UPDATE J set state=running    (overwrites)
   4   run handler                    run handler                   (double!)
   ```
2. **Why a WHERE clause alone doesn't save you**: even `UPDATE ... WHERE state = 'pending'` can be executed by both workers if both reads saw `state = 'pending'`. Postgres's default isolation level (`READ COMMITTED`) allows this. Explain the isolation level implication briefly.
3. **Three fixes, with pros and cons**:
   - **Table-level lock**: serializes all workers. Correct but kills throughput.
   - **Advisory lock per job id**: workable but requires extra machinery and forgotten-lock bugs.
   - **`SELECT FOR UPDATE SKIP LOCKED`**: the right answer; row-level, non-blocking for already-locked rows.

### What to write in docs/05_skip_locked.md (the deep dive)

This is one of the two most important docs in the lab. NARRATE has asked for Postgres internals — deliver them.

Required subsections:

1. **History**: added in Postgres 9.5 (2016) explicitly to support queue workloads. Before 9.5, job-queue-in-Postgres was considered an antipattern precisely because there was no way to do this claim without lock contention. Cite the [Postgres 9.5 release notes](https://www.postgresql.org/docs/release/9.5.0/) and the commit that introduced the feature.
2. **What `FOR UPDATE` does mechanically**: acquires a row-level exclusive lock (in Postgres terminology, a `ROW EXCLUSIVE` mode lock on the tuple via the multixact/xmax mechanism). The lock is held until the end of the transaction.
3. **What `SKIP LOCKED` changes**: instead of waiting for a locked row to become available (the default `FOR UPDATE` behavior) or raising an error (`NOWAIT`), the planner skips the row and returns the next one. Three-way contrast:
   ```
   FOR UPDATE          -> block until lock released
   FOR UPDATE NOWAIT   -> error immediately if any row locked
   FOR UPDATE SKIP LOCKED -> return the next non-locked row
   ```
4. **Consequence**: N workers can claim N different rows in parallel with zero contention — each takes a lock on a different row and skips past the others' locks. This is what makes Postgres-as-queue viable.
5. **What about the index?** Important subtlety: `SKIP LOCKED` skips locked *heap tuples*, but the index scan itself proceeds normally. So you need the claim index (phase 0, item 1) for this to perform well. Without the index, workers still do a full scan even if the skipping is cheap.
6. **Failure modes of `SKIP LOCKED`**:
   - **Long transactions on the jobs table**: if some unrelated `SELECT` holds a snapshot that sees old rows as pending, you can get weird interactions. Keep worker transactions tight.
   - **Autovacuum and bloat**: a busy queue table has enormous churn (rows constantly inserted and updated). Autovacuum settings may need tuning (`autovacuum_vacuum_scale_factor` lower for this table specifically).
   - **`NOTIFY` under long transactions**: relevant to Phase 10 — mention briefly.
7. **Benchmark expectations**: rough orders of magnitude — on a single machine, `SKIP LOCKED` claims can run at 5k–10k claims/sec with appropriate indexes. Not a rigorous benchmark, but an order-of-magnitude anchor.
8. **Other databases**:
   - MySQL 8.0+ has `SKIP LOCKED` too.
   - SQL Server has `READPAST` which is similar.
   - SQLite does not; SQLite-based queues use the single-writer nature of SQLite (which is its own kind of serialization).
9. **Diagram**: two workers racing for four rows, with one of them skipping past a locked row:
   ```
             workers
              A   B
              |   |
    ┌───┬─────v───v──────┐
    │ 1 │ LOCK A         │
    │ 2 │ LOCK A         │   <- A holds 1, 2   (single txn, two rows)
    │ 3 │    ─────LOCK B │   <- B skips 1,2, locks 3
    │ 4 │              B │   <- B locks 4
    │ 5 │                │   <- next poller would pick this
    └───┴────────────────┘
   ```
10. **Exercise**: run `SELECT pg_stat_activity.*` while two workers are running to watch the lock state live.

---

## Phase 3 — Leases (visibility timeout)

### What to build

- The claim query already sets `leased_until = now() + lease_seconds` (Phase 2). Now actually *use* it.
- A new field in the claim query's `WHERE`: a job is claimable if `state = 'pending'` **OR** (`state = 'running'` AND `leased_until < now()`). This second condition is what lets a stuck job be reclaimed.
- Alternatively — and cleaner — add a separate **reaper process** that periodically runs `UPDATE jobs SET state = 'pending', leased_until = NULL, leased_by = NULL WHERE state = 'running' AND leased_until < now() - <grace>`. The grace is a safety margin so a worker that's *almost* done doesn't race the reaper. Build both approaches and compare them in Phase 4 + 7.
- The handler call must be wrapped with an asyncio timeout slightly shorter than the lease, so a runaway handler is cancelled before the reaper steals its job. If the timeout fires, treat it as a normal exception.
- Allow handlers to optionally renew the lease: expose a `await ctx.renew_lease()` that the handler can call periodically for very long jobs. For the lab, most handlers will be short and won't renew; the one long handler (`slow.py`) will renew.

### What to write in docs/06_leases_and_visibility_timeout.md

1. **Origin of the concept**: SQS made the name "visibility timeout" popular. The pattern is older — it appears in DEC's MessageQueue, IBM MQ, and every subsequent queue system. The core idea is that a claim is a **time-bounded promise**, not a permanent transfer. Cite the [SQS developer guide on visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html).
2. **Why not just "the worker says when it's done"**: because the worker might never say anything. Hardware failure, Kubernetes pod eviction, power outage, `kill -9`, OS kernel panic, garbage-collection pause that exceeds timeouts. The design constraint is: *the system must be correct even if no worker is ever heard from again*.
3. **Lease duration tradeoff**:
   - Too short → healthy-but-slow handlers get their work stolen mid-execution, causing duplicate runs.
   - Too long → a crashed worker's job sits unclaimed for a long time, delaying user-visible work.
   - Typical: 2–5x the 99th-percentile handler runtime.
4. **Why a grace period in the reaper**: even with clock sync, a worker finishing at `leased_until + 1ms` and a reaper running at the same instant can race. Grace (say, 10 seconds) makes the reaper conservative.
5. **Lease renewal**: for long jobs. Two implementations:
   - **Explicit**: handler calls `renew_lease()` periodically.
   - **Implicit heartbeat**: a background task for each running job updates `leased_until` every N seconds. Covered in Phase 7.
6. **Failure mode: worker pauses past lease but isn't dead** (e.g., long GC pause, OS scheduler starvation). The reaper reclaims the job; the paused worker eventually wakes up and tries to mark it `succeeded`. That update must be *rejected* — either by a `WHERE leased_by = <my id>` condition, or by a compare-and-swap on `leased_until`. Document this specific trap.
7. **Diagram**: timeline of a lease's life with a crash mid-execution, showing when exactly the reaper reclaims:
   ```
   T=0    worker A claims J (leased_until=60)
   T=15   worker A starts running handler
   T=30   worker A's host crashes (SIGKILL from OS)
   T=60   lease expires; J is still state=running
   T=65   reaper runs, sees J with leased_until < now() - grace(5s wrong here; fix: grace=5)
   T=70   reaper transitions J back to pending
   T=71   worker B claims J, runs it
   T=79   worker B completes, J is succeeded
   ```

---

## Phase 4 — The reaper

### What to build

- `app/workers/reaper.py` — a process that runs its own loop:
  1. Every `reaper_interval_seconds`: `UPDATE jobs SET state = 'pending', leased_until = NULL, leased_by = NULL, last_error = COALESCE(last_error || E'\\n', '') || 'lease expired' WHERE state = 'running' AND leased_until < now() - <grace>`.
  2. Log how many rows were requeued.
- `cli.py` gets a `reaper` command.
- The reaper is a **separate process** from workers. This is deliberate: if workers and the reaper are the same process, a worker host dying also kills the only thing that would rescue its jobs.

### Key decisions

- **How many reapers should run?** In the lab, one. In production, at least two for HA, all running the same SQL (idempotent; duplicate reaps are no-ops because the `state = 'running'` condition no longer matches after the first one succeeds).
- **Should the reaper increment `attempts`?** Yes — a reclaimed job has effectively been attempted once (it got far enough to be claimed, something went wrong). If you don't, a bad job that always crashes its worker can loop forever with no attempt count increase.
- **What about the `last_error`?** Append "lease expired" so the audit trail shows whether this job died due to handler error or worker death — very different failure modes.

### What to write in docs/07_worker_crashes.md

1. **A taxonomy of worker failures**, with the right mental model for each:
   - **Handler exception**: the handler raised. The worker is alive and will clean up.
   - **Worker process death**: the worker process dies (segfault, OOM kill, `kill -9`). Leaves job in `running` state with a lease. Reaper handles.
   - **Worker host death**: the whole machine dies (power loss, network partition). Same as worker process death from the DB's perspective.
   - **Worker stuck**: the worker is alive but making no progress (deadlock, infinite loop, stuck on I/O). Leases expire. Reaper handles. **This is why leases, not heartbeats, are the primary mechanism** — a stuck worker could still send heartbeats if it had a thread doing so.
   - **Worker network partition**: worker ran the job successfully but can't report back. From DB's perspective: running + lease expiring. Reaper will reclaim; job runs twice. At-least-once semantics require idempotent handlers — foreshadow Phase 5.
2. **The single invariant the whole system guarantees**: no pending job is ever lost. `running` jobs with dead workers become pending again. The ONLY terminal states are `succeeded` and `dead`.
3. **Why the reaper is a separate process** (expanded from the "key decision" above): availability pairing. Worker pool dying doesn't kill the recovery mechanism.
4. **Real-world: what Kubernetes does to you**. A pod eviction sends `SIGTERM`, waits `terminationGracePeriodSeconds` (default 30), then `SIGKILL`. For a worker to be friendly under Kubernetes, it should:
   - Catch `SIGTERM`.
   - Stop taking new claims.
   - Let currently-running jobs finish (up to the grace period).
   - If the grace period is about to end, *voluntarily release the lease* on in-flight jobs (update leased_until to now).
   This makes graceful shutdown fast and avoids waiting for the reaper.
5. **Exercise**: start a worker, submit a job, `kill -9` the worker before the job completes. Watch the reaper requeue it N seconds later.

---

## Phase 5 — Retries, exponential backoff, and jitter

### What to build

- `app/queue/retry.py` with three strategy functions, all with the same signature `(attempts: int, base: float, cap: float) -> float` returning seconds to wait:
  - `fixed(attempts, base=5, cap=inf)` — always returns `base`.
  - `exponential(attempts, base=2, cap=3600)` — returns `min(cap, base ** attempts)`.
  - `exponential_full_jitter(attempts, base=2, cap=3600)` — returns `random.uniform(0, min(cap, base ** attempts))`.
  - `exponential_decorrelated_jitter(attempts, base=2, cap=3600, last_wait)` — `min(cap, random.uniform(base, last_wait * 3))`. (This is the AWS Architecture Blog's recommended form.)
- On job failure in the worker: if `attempts < max_attempts`, compute `delay = strategy(attempts)`, set `run_at = now() + delay`, `state = pending`, `leased_until = NULL`. If `attempts >= max_attempts`, set `state = 'dead'` (Phase 6 defines this more fully).
- Each handler can optionally declare its own strategy via the registry (default: `exponential_full_jitter`).
- Some exceptions should NOT be retried — e.g., a `ValueError` on malformed payload will fail identically on retry. Support raising a special `NonRetryable` exception from handlers that skips retries and sends the job straight to `dead`.

### What to write in docs/08_retries_and_backoff.md (the other deepest doc)

This is the doc where NARRATE gets the mathematical intuition. Required subsections:

1. **Why retry at all**: transient failures exist. A network blip, a database deadlock, a downstream 503, a load spike. Most production failures are transient. Permanent failures (bad payload, missing dependency) should not retry — see `NonRetryable` above.
2. **The naive approach: retry immediately**. Why it fails: if the downstream is down, you hammer it the instant it comes back up, knocking it down again. The "thundering herd."
3. **The next approach: fixed delay.** Every retry waits N seconds. Better, but every worker retries at the same time, still a herd.
4. **Linear backoff**: wait `attempts * N` seconds. Slightly better. Still synchronized across workers.
5. **Exponential backoff**: wait `base ** attempts`. First retry = 2s, then 4, 8, 16, 32, 64, 128, 256, 512. This is the canonical form. Derivation: if downstream capacity doubles at some rate during recovery, exponential retry consumes a constant fraction of the recovering capacity.
6. **The cap**: without a cap, attempts 20 is `2^20 = 12 days`. Clearly wrong. Set `cap = 1 hour` or similar. This bounds the worst-case delay.
7. **The herd is still there**: if 1000 workers all failed at T=0 with exponential backoff, they all retry at T=2, T=4, T=8 — same moment each time. **Jitter solves this.**
8. **Jitter variants** (cite the [AWS Architecture Blog "Exponential Backoff And Jitter" post by Marc Brooker](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)):
   - **Full jitter**: `delay = random.uniform(0, base * 2^attempts)`. Spreads retries uniformly across a growing window.
   - **Equal jitter**: `delay = 0.5 * backoff + random.uniform(0, 0.5 * backoff)`. Less variance, same mean.
   - **Decorrelated jitter**: `delay = random.uniform(base, 3 * last_delay)`. Each retry's delay is based on the previous retry's delay, not on the attempt count. Often gives the best empirical results for heavily-loaded systems.
   - The AWS post includes simulated results — reproduce the argument: full jitter wins on reducing load on the downstream; equal jitter trades some load reduction for lower variance in completion time; decorrelated is the current recommended default.
9. **Retry storm prevention at the infrastructure level**: beyond per-job backoff, production systems add a circuit breaker — if the last N failures exceed some rate, stop retrying entirely for a cool-down. Out of scope for this lab but mention.
10. **When NOT to retry**: `NonRetryable`-class errors. Malformed payloads. Payments where the user's card was declined (the card will still be declined in 2 seconds). Authentication failures. Any error where the cause is deterministic.
11. **Relation to HTTP**: NARRATE has studied HTTP idempotency. Retries in an HTTP client (like the `Retry-After` header, urllib3's retry mechanics) use the same patterns. The handler making an HTTP call has two layers of retry: the HTTP client's retries, and the job queue's retries. Mention this double-layer carefully — they should not multiply catastrophically.
12. **Diagram**: four small plots (ASCII-approximate or described), one per strategy, showing delay on y-axis vs attempt number on x-axis. Show the spread for jitter variants — same horizontal axis, but a shaded region indicating the possible delays rather than a single line.
13. **Exercise**: submit 50 instances of a handler that always raises `TemporaryError`. Watch the retry schedule in the DB. Notice how full-jitter vs no-jitter spreads them out.

---

## Phase 6 — Dead letter queue

### What to build

- The `dead` state already exists from Phase 0. Phase 5 already writes to it. Now:
- `GET /jobs/dead` endpoint returning dead jobs for inspection.
- `POST /jobs/{id}/revive` endpoint that moves a specific dead job back to `pending` with `attempts = 0`. Used after a human has fixed whatever caused it to die.
- A metric / log line every time a job moves to dead, including the final error. This is the single most important signal for an on-call engineer.

### What to write in docs/10_dead_letter_queue.md

1. **Why DLQ exists**: without it, a permanently broken job (e.g., a handler that always raises due to a bug) retries forever, consuming worker time and filling logs. DLQ is the "give up, but don't forget" bucket.
2. **DLQ is actually a sub-state of failed**: philosophically, a dead job is one that "failed and we gave up retrying." In some systems (SQS) the DLQ is a separate queue; in DB-backed systems, it's a state flag. Same concept, different storage.
3. **When a job lands in DLQ, what does a human do?**
   - Read `last_error` to diagnose.
   - Fix the underlying cause (deploy a bug fix, fix data).
   - Revive the job (or delete it if it's no longer needed).
4. **DLQ runaway**: if your DLQ has 10,000 jobs in it, you have a bug, not a job problem. An alert should fire when DLQ depth crosses a threshold.
5. **How SQS, Celery, Sidekiq each handle this**: SQS has an explicit DLQ with a redrive policy. Celery has `task_reject_on_worker_lost` and dead-letter exchanges when using RabbitMQ. Sidekiq has the "Dead" tab in its UI with a 25k-job, 6-month retention by default.
6. **Exercise**: submit a handler that always raises. Watch the attempts counter increase, and observe the exact moment it transitions to `dead`. Then call `/jobs/{id}/revive` and see the attempt counter reset.

---

## Phase 7 — Heartbeats

### What to build

- An alternative/complementary liveness mechanism. While the handler is running, a background task inside the worker process updates `leased_until = now() + lease_seconds` every `heartbeat_interval` (e.g., every 15 seconds for a 60-second lease).
- This lets lease duration be much shorter (say, 30s) without stealing jobs from slow handlers — because slow-but-alive handlers bump their own lease.
- The worker coordinates the handler coroutine and the heartbeat coroutine with a shared asyncio Task group; if either one crashes, the other is cancelled.

### Key decision

- **Heartbeats vs fixed long leases**: two different philosophies.
  - Long lease (no heartbeat): simpler; one DB write per claim. Drawback: stuck worker's job is stuck for the lease duration.
  - Short lease + heartbeat: more DB writes during execution, but faster recovery. Drawback: a network-partitioned-but-alive worker keeps heartbeating, and a second worker won't steal the job even though the original worker's work is going to be wasted (it can't commit).
- Hybrid: short lease + heartbeat + compare-and-swap on final update. This is what most mature systems do.

### What to write in docs/11_heartbeats_vs_leases.md

1. **The same problem, two solutions**: both heartbeats and long leases answer "how long does a worker get to not be heard from before we assume it's dead?" Leases answer it via one upfront commitment; heartbeats answer it via a stream of reassurances.
2. **Tradeoff table**:
   | | Long lease | Short lease + heartbeat |
   |---|---|---|
   | Recovery time on crash | ~lease duration | ~heartbeat interval |
   | DB writes per job | 2 (claim, finish) | 2 + 1 per heartbeat interval |
   | Complexity | simple | two coroutines must coordinate |
   | Behavior under network partition | fine (job gets stolen) | subtle (see below) |
3. **The network-partition edge case**: a worker is alive and heartbeating, but cannot reach the downstream service the handler needs. The heartbeat keeps the lease; the job makes no progress. The system "looks healthy" from the queue's perspective. Solution: **inside the handler**, raise a timeout if the downstream is unresponsive; the handler exception triggers retry. The heartbeat is for *process liveness*, not *work progress*.
4. **What real systems do**: Celery uses long leases (`visibility_timeout`) by default for SQS backend. Sidekiq uses heartbeats. Temporal uses heartbeats extensively. The choice is system-philosophical more than correctness-driven.
5. **Implementation trap**: the heartbeat task and handler task must share a lease identifier so that, if the reaper reclaimed the job due to a missed heartbeat, neither task tries to commit the result. Compare-and-swap on `leased_by` or a monotonic `lease_version` column is the way.

---

## Phase 8 — Scheduled jobs

### What to build

- The `run_at` column already exists. Phase 0 defaults it to `now()`. Now expose it in the `enqueue` API: `enqueue(..., run_at=now() + timedelta(hours=1))`.
- Optionally a `delay_seconds` convenience: `enqueue(..., delay_seconds=3600)`.
- The claim query already respects `run_at <= now()` (Phase 2), so no worker changes needed.

### What to document (in the scheduled-jobs section of 03_job_state_machine.md or a small docs/08_scheduled_jobs.md)

1. **Scheduling is free in this design**: `run_at` is just a filter. The queue doesn't need a separate scheduler process.
2. **vs cron**: cron schedules are recurring and fire on wall-clock time. This is one-shot and fires when ready. Combine them by having a cron-like periodic producer that enqueues jobs on schedule — this is what `celery beat` does.
3. **Clock skew**: `run_at` is evaluated by Postgres's clock (from `now()`). Workers don't need synchronized clocks for this to work correctly. This is a real benefit over distributed schedulers.

---

## Phase 9 — Priority and named queues

### What to build

- `priority` column already exists (Phase 0). The claim query already orders by `priority DESC, run_at ASC` (Phase 2). Now:
- Accept priority in the `enqueue` API.
- Accept `queue_name`. The claim query takes a `queue_name` parameter and filters. A worker is started with a list of queue names it consumes from.
- A worker that consumes from multiple queues should round-robin between them, otherwise a flood of `emails` jobs starves `billing`.

### What to write (small section in docs/03_job_state_machine.md or docs/09_priority_and_queues.md)

1. **Priority inversion**: high-priority jobs can still wait behind a long-running low-priority job that already claimed a worker. Real fix: enough workers that some are always free. Priority doesn't preempt running work.
2. **Why named queues**: separation of concerns (email workers don't have to know about billing code), resource isolation (slow jobs on their own pool can't starve fast ones), operational blast radius (a bug in the billing queue doesn't take down email).
3. **Common pattern**: one queue per *SLA class* rather than per *domain*. "fast" (p99 < 1s), "standard" (p99 < 1m), "slow" (p99 < 1h), "batch" (best-effort).

---

## Phase 10 — `LISTEN/NOTIFY` push mode

### What to build

- `app/queue/notify.py`. In the enqueue path, after `INSERT`, also execute `NOTIFY jobs_new, '<queue_name>'`.
- In the worker loop, run a dedicated asyncio task that opens a raw asyncpg connection (not through SQLAlchemy's pool) and does `LISTEN jobs_new`. When a notification arrives, it sets an asyncio Event.
- The worker's poll loop waits on `Event.wait()` with a timeout of `poll_interval_seconds`. If the event fires, claim immediately; otherwise fall back to polling.

### Key subtleties

- **`NOTIFY` is transactional**. Notifications are delivered only after the enqueuing transaction commits. So the listener never gets notified about a job that doesn't yet exist.
- **`NOTIFY` can be lost** if the listener is disconnected at the moment. Therefore the poll loop is still required as a safety net — `LISTEN/NOTIFY` is a latency optimization, not a correctness mechanism. State this explicitly.
- **`NOTIFY` payloads are size-limited** (~7.8 KB after encoding). Don't put the job body in the payload; put just the queue name or a job id.

### What to write in docs/12_listen_notify.md

1. **What it is mechanically**: Postgres's built-in pub/sub. `LISTEN channel` subscribes the connection; any session calling `NOTIFY channel, 'payload'` causes all listeners to receive the payload on their next client poll. The backend holds pending notifications in shared memory queued for each listener session.
2. **Why it's useful here**: the naive poller wastes DB calls when idle. With `LISTEN/NOTIFY`, an idle worker blocks on `poll()` (in asyncpg, `wait_for_notify`) and is woken the instant a job is enqueued. Best of both worlds: near-zero idle cost, sub-millisecond latency.
3. **Why it's not sufficient on its own**: notifications can be missed across reconnects or during the worker's own restart. The polling fallback covers these gaps. *Correctness requires the poll; `LISTEN/NOTIFY` is pure latency improvement.*
4. **Why connection is dedicated**: asyncpg's `LISTEN` requires a connection not participating in a pool (pool connections get returned and re-checked-out, breaking the subscription). Use a separate raw connection per worker for listening; use the pool for claims.
5. **Failure modes**: if transactions on the producer side stay open for a long time, NOTIFY is buffered and delayed. In a queue workload this isn't usually an issue — enqueue transactions should be tiny — but worth knowing.
6. **Comparison to real brokers' push**: Redis `BLPOP` blocks until an item is pushed. RabbitMQ pushes over AMQP. Kafka consumers long-poll. All solve the same idle-waste problem as `LISTEN/NOTIFY`, with different throughput and durability profiles.

---

## Phase 11 — Crash simulation harness

### What to build

- `app/handlers/crashy.py`: a handler that, based on payload flags, can:
  - Raise an exception at a configurable point in its logic.
  - `os._exit(1)` (hard kill the worker process without cleanup).
  - Sleep past the lease.
  - Return successfully (control case).
- A small CLI: `cli.py crash-test --mode=exit|raise|timeout --count=10` which enqueues 10 crashy jobs with that behavior and spawns several workers to process them.

### Required scenarios to run and document

Each scenario should have an expected DB state at various points, which the doc describes:

1. **Handler raises every time, max_attempts=3**: observe `attempts=1 → failed → pending → attempts=2 → failed → pending → attempts=3 → dead`. Count the retries. Time them to verify exponential backoff.
2. **Worker hard-exits mid-job**: job stays `running` with a lease. After lease duration + reaper grace, reaper requeues. Other workers claim. Verify exactly once more — i.e., in the end the job ran fully to completion once (twice counting the crashed attempt). Observe the `attempts` counter.
3. **Handler sleeps past lease** (lease=5s, handler sleeps 10s): the handler is cancelled by the worker's asyncio timeout before the lease expires; treated as exception; retried. Contrast with *no* asyncio timeout, which would have the reaper reclaim the job AND the original handler eventually succeed and try to update the DB — the compare-and-swap on `leased_by` must reject that update. Document this fully.
4. **Entire worker pool killed during a burst**: enqueue 100 jobs, let 3 workers start on them, `kill -9` all 3. After reaper runs, all non-complete jobs are `pending` again. Start new workers; they finish the rest. Total completions = 100 (plus some partial re-runs if handlers weren't idempotent).

### What to write in docs/09_idempotency.md

Required subsections:

1. **Definition**: running a function N times has the same observable effect as running it once. A handler is idempotent if this property holds.
2. **Why it matters here**: at-least-once delivery (which is what we have) means any handler *will* be run more than once eventually. Not occasionally — inevitably. Design assumes this.
3. **Examples, with mitigations**:
   - `send_email(to, subject, body)` — non-idempotent (user gets two emails). Mitigation: include a unique `dedup_key` (e.g., the job id) in the email provider's idempotency header; provider de-duplicates.
   - `charge_card(amount, token)` — non-idempotent (charges twice). Mitigation: same pattern — Stripe accepts an `Idempotency-Key` header.
   - `increment_counter(user_id)` — non-idempotent. Mitigation: use a job-id-keyed table that records "we did this increment" and check before doing it again. Or make the operation *compare-and-swap* instead.
   - `set_user_email(user_id, new_email)` — already idempotent. Running twice is the same as once.
4. **Connection to NARRATE's HTTP work**: PUT is idempotent, POST is not. Same framework. The difference with HTTP is that the server chose the shape of the endpoint. Here, the handler author chooses, but must do so deliberately, knowing at-least-once is the default.
5. **Pattern: write idempotency table**. A `processed_jobs` table with `(job_id PRIMARY KEY, processed_at)`. At the start of the handler, `INSERT ... ON CONFLICT DO NOTHING`. If the insert returns zero rows, the handler has been run before — skip the side effects. This is a well-known pattern; document it as the default for non-naturally-idempotent handlers.
6. **Limits**: you can't always make a handler idempotent. Sending a physical letter, for example. For these, you reduce the *probability* of duplicates (tight leases, graceful shutdowns) but accept that under extreme failures, duplicates happen.

### What to write in docs/13_delivery_semantics.md

1. **The three classical semantics**:
   - **At-most-once**: every job runs at most one time. Can be lost. Simple, unsafe.
   - **At-least-once**: every job runs at least one time. Can be duplicated. Safe if handlers are idempotent. **This is what our system delivers.**
   - **Exactly-once**: every job runs exactly one time. In the strict sense, **impossible** in a distributed system. In a practical sense, it can be approximated by at-least-once + idempotent handlers + idempotency keys in downstream systems.
2. **Why exactly-once is impossible**: the Two Generals' Problem. If a handler completes a downstream side effect and then fails to report back to the queue, the queue cannot know whether the side effect happened. Any protocol that tries has the same flaw recursively.
3. **What Kafka's "exactly-once" actually means**: within a single Kafka cluster, with transactional producers and consumer groups, Kafka gives you exactly-once semantics *for Kafka-internal operations*. It does **not** give you exactly-once for arbitrary side effects. Be precise here.
4. **Practical advice**: design every handler to be idempotent. Treat "exactly-once" as a marketing word. If a downstream system supports idempotency keys, use them.

---

## Phase 12 — Docs

Each doc follows the same template as the auth/session labs but with deeper "first principles" and "history" sections because NARRATE said these concepts are new. The per-doc subsection lists above are the *minimum* — each doc should have:

1. **Problem statement** (what goes wrong without this).
2. **First-principles derivation** (build up from simpler primitives).
3. **History** (when and why was it invented; which system popularized the current form).
4. **Mechanism walkthrough** (how it works, step by step, with diagrams).
5. **Code pointer** (reference the files in this repo that implement it).
6. **Failure modes** (what breaks, what the attacker/adversary exploits).
7. **Tradeoffs** (what you pay for this; alternatives).
8. **Real-world comparisons** (how Celery, SQS, Sidekiq, Kafka, etc. implement the same concept, and how their choices differ).
9. **Exercises** (2–3 concrete things NARRATE can try in the local system).

### docs/14_where_db_queues_break.md

Explicit doc for the "where this design becomes the wrong choice" answer. Required subsections:

1. **Throughput ceiling**: empirically, ~5k–10k claims/sec on a well-tuned Postgres on a reasonable machine. Beyond that: contention on the claim index, autovacuum can't keep up with churn, WAL becomes the bottleneck.
2. **Fanout**: if a single job produces 10,000 sub-jobs, the insert rate spikes. Postgres is fine for a burst, but sustained high-fanout workloads show broker advantages (Kafka's log-structured storage handles this more gracefully).
3. **Strict FIFO-per-key at scale**: to guarantee "all jobs with user_id=X run in order," you need more than we've built. Kafka partitions by key natively.
4. **Cross-datacenter replication**: Postgres logical replication can do it but has operational complexity. Kafka's MirrorMaker is purpose-built.
5. **Bottom line**: DB queues are excellent up to the point where the DB becomes the bottleneck. For many applications, they're enough forever.

### docs/15_celery_comparison.md

Map every concept you've built back to Celery terminology:

| Your lab | Celery |
|---|---|
| `jobs` table | broker (Redis/RabbitMQ) + result backend |
| `enqueue()` | `task.delay()` or `task.apply_async()` |
| `handler_name` | task name |
| `payload` | task args/kwargs |
| `claim` | broker's `BRPOP` or basic.consume |
| `leased_until` | `visibility_timeout` (SQS backend) or broker ack |
| Reaper | broker's redelivery on missed ack |
| `max_attempts` | `autoretry_for` with `max_retries` |
| Exponential backoff | `retry_backoff=True` |
| Jitter | `retry_jitter=True` |
| Dead state | `task_reject_on_worker_lost` + dead-letter exchange |
| `LISTEN/NOTIFY` | broker push (AMQP basic.deliver) |
| Worker pool | `celery worker -c N` |
| Heartbeats | `broker_heartbeat` |
| Scheduled (`run_at`) | `apply_async(eta=...)` or `countdown=...` |

Then: "reading Celery's documentation with this map in hand should feel like reading a dialect of a language you already speak." That's the pedagogical payoff.

### docs/16_further_reading.md

Point at real production systems for NARRATE to read:
- [pg-boss (Node.js)](https://github.com/timgit/pg-boss) — very close in design to what we built; good code to read.
- [River (Go)](https://riverqueue.com/) — modern, cleanly written, SKIP LOCKED-based.
- [Oban (Elixir)](https://github.com/oban-bg/oban) — excellent docs explaining the same concepts.
- [SolidQueue (Ruby, Rails 8 default)](https://github.com/rails/solid_queue) — recent; Rails team chose DB queue as the default for a reason; read their design doc.
- [GoodJob (Ruby)](https://github.com/bensheldon/good_job) — earlier Rails-Postgres queue; good README.
- AWS Architecture Blog: "Exponential Backoff And Jitter" (Marc Brooker).
- SQS Developer Guide: visibility timeout section.
- PostgreSQL docs: SELECT FOR UPDATE SKIP LOCKED; LISTEN/NOTIFY.

---

## Testing scenarios (end-to-end)

Claude Code should add a `docs/testing.md` (or include in README) with these scenarios as runnable procedures — each one is a story NARRATE runs to cement a concept.

1. **Baseline happy path**: start 1 worker. Enqueue 10 `send_email` jobs. Watch them process in ~2 seconds. DB shows 10 `succeeded`.
2. **Concurrency**: start 4 workers. Enqueue 1000 `send_email` jobs. Time to drain. Verify no job ran twice (count `succeeded` = 1000, not higher). Check `SELECT count(*) FROM jobs GROUP BY state` — should be 1000 succeeded, 0 anything else.
3. **Claim race demonstration (before SKIP LOCKED)**: temporarily disable SKIP LOCKED. Start 4 workers on 100 jobs. Observe double-processing (some email handler prints appear twice). Reenable SKIP LOCKED. Reset. Re-run. Double prints gone.
4. **Crash recovery**: enqueue 5 slow jobs (each sleeps 30s). After they're claimed, `kill -9` the worker. Start the reaper. Wait `lease + grace`. Watch reaper log the requeue. Start a new worker. Jobs complete. `attempts` column shows 2 for each.
5. **Retry + backoff visualization**: enqueue 1 job that always fails, max_attempts=5. Tail the jobs table with `watch -n 1 "psql -c 'select attempts, state, run_at - now() from jobs order by created_at desc limit 1'"`. Watch the `run_at` gap grow exponentially.
6. **DLQ**: same as above but wait until the job moves to `dead`. Verify `GET /jobs/dead` returns it. Revive it via `POST /jobs/{id}/revive`. See it run again.
7. **Scheduled**: enqueue a job with `delay_seconds=60`. Verify no worker picks it up for 60 seconds, then exactly one does.
8. **Push mode latency**: with 1 worker, poll interval = 10s, enqueue a job. It takes ~10s to be picked up. Enable `LISTEN/NOTIFY`. Enqueue again. Picked up in milliseconds.
9. **Priority**: enqueue 100 low-priority jobs, then 1 high-priority. Start worker. Verify high-priority runs first (or among the first few that were already in flight).
10. **Non-idempotent handler trap**: use `charge_card` handler that appends to a `charges` table. Simulate the lease-expiry race (handler is slow; lease expires; reaper requeues; original eventually finishes). Observe TWO rows in the charges table. Now add the idempotency-table pattern from `docs/09_idempotency.md` to `charge_card`. Re-run the same scenario. One row.

---

## Implementation notes for Claude Code

1. **Write the doc for a concept before the code that uses it.** Usually documentation trails code; for this lab, deriving the doc first forces the code to be clean. Build iteratively: write doc skeleton for phase → build code → revise doc with cross-references to the actual file paths.
2. **Do not use Celery, Redis, RabbitMQ, Kafka, Dramatiq, RQ, or any other queue library as a convenience.** The only dependencies relevant to queueing are `sqlalchemy`, `asyncpg`, `pydantic`, and the standard library. If tempted, stop and consult the doc's framing.
3. **Use asyncpg directly for `LISTEN/NOTIFY`**, not through SQLAlchemy. SQLAlchemy's pool model doesn't fit the long-lived single-connection requirement of LISTEN. Use SQLAlchemy for everything else.
4. **Keep worker transactions short.** The claim is one statement. The handler runs *outside* a transaction. The finish update is one statement. Long-lived transactions on the jobs table hurt everyone on the DB.
5. **Timestamps are always UTC.** All columns are `timestamptz`. Python code uses `datetime.now(UTC)`.
6. **The worker must log the job id and handler name on every claim.** Operational fundamentals — otherwise when you debug you have no trail.
7. **The reaper's grace period is a config, not a hard-coded 10.** Make it tunable so NARRATE can shorten it for fast-running demo scenarios.
8. **The `handler_name` → function mapping is *only* the registry dict.** Do not import handlers in the worker by string path (e.g., `importlib.import_module`). Pickled/reflection-based dispatch is what makes Celery workflows brittle; we explicitly reject it.

---

## Closing note for NARRATE

The concepts in this lab — leases, state machines, idempotency, retries, backoff, jitter, at-least-once semantics, push vs poll — are not queue-specific. They are the vocabulary of distributed systems. Every distributed system you will ever build or debug uses some variation of them. A DNS resolver with negative caching, a CDN with cache warming, a replication protocol with read-after-write consistency, a file sync tool, a webhook delivery system, a CI runner — all of them have a state machine, a retry policy, a failure-recovery mechanism, and a delivery-semantics choice. Getting fluent in these concepts via a small, observable system (one table, one worker loop, one reaper) is the most leveraged thing you can do.

When you read a production queueing system's blog post after this lab, you should find it boring — "oh, that's just exponential backoff with decorrelated jitter and short leases with heartbeats" — rather than mysterious. That's the goal.
