# NARRATE Queue Lab

A background job queue built on **PostgreSQL alone** — no Redis, no RabbitMQ, no Celery, no Sidekiq. The point is to derive the job-queue pattern from first principles so that the next time you read Celery's or pg-boss's docs, everything in them is something you've already re-invented.

> **New to this?** Read the docs in numerical order. Every concept is introduced from scratch in [docs/01_why_queues_exist.md](docs/01_why_queues_exist.md). No prior knowledge of Celery or message brokers is assumed.

---

## What you're building

A small system with three parts:

1. A **producer** (the FastAPI app in [app/api/submit.py](app/api/submit.py)) that accepts `POST /jobs` and inserts a row in a table called `jobs`.
2. A **worker** (the loop in [app/workers/worker.py](app/workers/worker.py)) that repeatedly looks at the `jobs` table, grabs one row, runs the associated Python function, and marks the row as done.
3. A **reaper** (the loop in [app/workers/reaper.py](app/workers/reaper.py)) that rescues jobs whose worker died mid-execution.

That's it. Everything else in this lab is about making those three parts correct under concurrency, crashes, retries, and failures.

---

## Quickstart

```bash
# 1. Start Postgres
docker compose up -d

# 2. Install deps
pip install -r requirements.txt

# 3. Copy env
cp .env.example .env

# 4. Create the jobs table
alembic upgrade head

# 5. Run a worker (in one terminal)
python -m app.cli worker

# 6. Run the reaper (in another terminal)
python -m app.cli reaper

# 7. Run the HTTP API (in a third terminal)
python -m app.cli api

# 8. Submit a job (anywhere)
python -m app.cli submit send_email --payload '{"to":"a@b.com","subject":"hi"}'

# 9. Watch queue state
python -m app.cli stats
```

See [docs/testing.md](docs/testing.md) for scenarios that demonstrate each concept.

---

## Table of contents

| # | Doc | What it teaches |
|---|---|---|
| 00 | [00_framing.md](docs/00_framing.md) | Vocabulary; what "job queue" actually means |
| 01 | [01_why_queues_exist.md](docs/01_why_queues_exist.md) | The latency + failure + retry problem in web requests |
| 02 | [02_poll_vs_push.md](docs/02_poll_vs_push.md) | The central tradeoff in all event-driven systems |
| 03 | [03_job_state_machine.md](docs/03_job_state_machine.md) | The five job states and every transition |
| 04 | [04_naive_polling_fails.md](docs/04_naive_polling_fails.md) | Why two workers fight over a single job |
| 05 | [05_skip_locked.md](docs/05_skip_locked.md) | ★ deep dive: Postgres's queue-friendly lock feature |
| 06 | [06_leases_and_visibility_timeout.md](docs/06_leases_and_visibility_timeout.md) | Time-bounded claims on jobs |
| 07 | [07_worker_crashes.md](docs/07_worker_crashes.md) | What the system must preserve when a worker dies |
| 08 | [08_retries_and_backoff.md](docs/08_retries_and_backoff.md) | ★ deep dive: exponential backoff + jitter math |
| 09 | [09_idempotency.md](docs/09_idempotency.md) | Why handlers must be safe to run twice |
| 10 | [10_dead_letter_queue.md](docs/10_dead_letter_queue.md) | The "gave up" bucket for permanently-broken jobs |
| 11 | [11_heartbeats_vs_leases.md](docs/11_heartbeats_vs_leases.md) | Two different ways to detect dead workers |
| 12 | [12_listen_notify.md](docs/12_listen_notify.md) | Postgres pub/sub: turning polling into push |
| 13 | [13_delivery_semantics.md](docs/13_delivery_semantics.md) | At-most / at-least / exactly-once explained |
| 14 | [14_where_db_queues_break.md](docs/14_where_db_queues_break.md) | When to reach for a real broker |
| 15 | [15_celery_comparison.md](docs/15_celery_comparison.md) | The map from this lab's vocab to Celery's |
| 16 | [16_further_reading.md](docs/16_further_reading.md) | Production systems worth reading |

---

## Folder map

```
app/
├── config.py              # pydantic-settings from .env
├── db/session.py          # async SQLAlchemy engine
├── models/job.py          # the ONE table that is the entire queue
├── queue/
│   ├── enqueue.py         # producer API (insert a row)
│   ├── claim.py           # SELECT FOR UPDATE SKIP LOCKED + lease CAS
│   ├── retry.py           # fixed / exponential / jittered backoff
│   ├── notify.py          # LISTEN/NOTIFY for push wakeups
│   └── errors.py          # NonRetryable + other sentinels
├── handlers/
│   ├── registry.py        # name → coroutine lookup
│   ├── send_email.py      # toy handler
│   ├── charge_card.py     # deliberately non-idempotent
│   ├── crashy.py          # configurable failure modes
│   └── slow.py            # long-running; uses lease renewal
├── workers/
│   ├── worker.py          # claim → run → succeed/retry/die
│   └── reaper.py          # requeue jobs with expired leases
├── api/submit.py          # FastAPI enqueue + inspect
└── cli.py                 # typer: worker, reaper, submit, api, stats
```
