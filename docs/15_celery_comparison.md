# 15 — The Celery map

Everything you built in this lab has a direct counterpart in Celery. Once you have this map, reading Celery's documentation should feel like reading a dialect of a language you already speak.

## Celery in 30 seconds

- **Celery** is a Python library with three parts:
  - **Task framework** — `@task` decorators, `.delay()` / `.apply_async()`.
  - **Broker client** — talks to Redis, RabbitMQ, SQS, or SQL DB.
  - **Worker runtime** — the process that pulls from the broker and runs tasks.

- What we built is the broker + worker runtime. Celery on top of Redis: the broker is Redis; the worker runtime is Celery's. Celery on top of our system would mean configuring Celery's `broker_url` to point at our `jobs` table — which, as you now know, is exactly what Celery's `"db+..."` broker does.

## The mapping

| This lab's concept | Celery's term | Notes |
|---|---|---|
| `jobs` table | broker (Redis / RabbitMQ / Postgres) + result backend | In Celery they can be two systems; ours is one |
| `enqueue(handler_name, payload, ...)` | `task.apply_async(args, kwargs, ...)` or `task.delay(...)` | `delay` is shorthand for `apply_async` with default options |
| `handler_name` | task name | In Celery it's a dotted path `myapp.tasks.send_email` by default |
| `payload` | task `args` and `kwargs` | Celery's payload is pickled by default; we use JSON |
| registry mapping name → coroutine | Celery's app registry | Populated by `@task` decorators at import time |
| Atomic claim (`SELECT FOR UPDATE SKIP LOCKED`) | Broker's "reserve" / `BRPOP` / AMQP `basic.consume` | Redis uses Lua scripts + BRPOP for atomicity |
| `leased_until` | `visibility_timeout` (SQS backend), `broker_transport_options['visibility_timeout']` (Redis backend) | Same concept |
| Reaper's "requeue expired leases" | Broker's built-in redelivery on missed ack | Celery workers ack on success; unacked messages are re-delivered after visibility_timeout |
| `max_attempts` | `autoretry_for` + `max_retries` | Set on the task definition |
| `exponential_full_jitter` strategy | `retry_backoff=True` + `retry_jitter=True` | Celery 4.0+ supports this; default was fixed delay before |
| `dead` state | `task_reject_on_worker_lost`, dead-letter exchange on RabbitMQ | Celery's DLQ story is broker-dependent and less unified than ours |
| `NonRetryable` exception | `reject_on_worker_lost` + explicit raise | Celery has `Reject(requeue=False)` and `Ignore` |
| `LISTEN/NOTIFY` | Broker's push delivery (AMQP `basic.deliver`, Redis `BLPOP` blocking) | Built into every mature broker |
| Worker pool | `celery -A app worker -c N` | N processes |
| Heartbeats | `broker_heartbeat` (for broker connection health), per-task soft/hard time limits | Celery heartbeats are mostly for broker connection liveness, not job lease renewal |
| `run_at` | `eta` or `countdown` on `apply_async` | `countdown=30` means "run in 30 seconds" |
| `priority` | `priority` kwarg on `apply_async` (broker-dependent; works with RabbitMQ and SQS FIFO) | Redis broker doesn't support priorities natively |
| `queue_name` | `queue` kwarg or `task_routes` config | Celery routes tasks to queues the same way |
| `crash-test` harness | `celery -A app inspect active` + manual testing | Celery has no built-in crash simulator |

## Celery tasks translated

Celery source:

```python
from celery import Celery

app = Celery("myapp", broker="redis://localhost:6379/0")

@app.task(
    bind=True,
    autoretry_for=(TransientError,),
    retry_backoff=True,
    retry_jitter=True,
    max_retries=5,
)
def send_email(self, to, subject, body):
    provider.send(to, subject, body)

# later:
send_email.delay("a@b.com", "hi", "ok")
```

Equivalent in this lab:

```python
from app.handlers.registry import register

@register(
    "send_email",
    retry_strategy="exponential_full_jitter",  # equivalent to retry_backoff + retry_jitter
)
async def send_email(payload, ctx):
    await provider.send(payload["to"], payload["subject"], payload["body"])

# later:
await enqueue(session, "send_email", {"to":"a@b.com","subject":"hi","body":"ok"}, max_attempts=5)
```

The shape is the same. The differences:

- Our handler receives a `payload` dict and a `ctx`. Celery's receives named args (because of the `bind=True` signature convention).
- Our retry policy is a strategy name passed to the decorator; Celery's is a combination of decorator flags.
- Our enqueue is an `await`-able async function; Celery's is a sync call on a proxy object (`.delay()`).

## What Celery adds that we don't

1. **Chains, groups, chords.** Celery's "canvas" — `chain(task_a.s(), task_b.s())` runs A then B with B receiving A's output. `group(...)` runs tasks in parallel and collects results. `chord(...)` is "group then callback." This is a **workflow** layer on top of jobs, not really a queueing feature. Temporal, Prefect, Dagster specialize in this.
2. **Result backend.** Celery can store the return value of a task so the producer can retrieve it later (`AsyncResult.get()`). Implemented by writing the result to a backend (Redis, database). Useful for "fire a job and then poll for its result." Our lab does not have a result backend; handlers are void-returning.
3. **Beat scheduler.** A separate process that publishes tasks on a schedule (like cron). Our lab supports scheduled-once jobs via `run_at`, but for *recurring* jobs you'd add a tiny cron-like producer.
4. **Monitoring UI (Flower).** Web UI for inspecting task state. Our lab has `/jobs/{id}` and `/stats` endpoints; you could build a UI on top.
5. **Signals / events.** Celery emits events that tools like Flower consume. Our logging does this more crudely.
6. **Prefork concurrency.** Celery workers use a pool of child processes by default (spawning a new one per task for isolation). Our lab uses asyncio concurrency — lighter-weight but requires handlers to be async.

## What's better about our design

1. **Transactional enqueue with business data.** You enqueue in the same transaction as the DB write that triggered it. If the transaction commits, the job exists. If it rolls back, the job never existed. Celery with Redis broker gives up this guarantee — a `send_email.delay()` happens immediately, even if the enclosing DB transaction rolls back. (The "outbox pattern" is how you get it back with a Redis broker.)
2. **One fewer service.** Your business data lives in Postgres. Your jobs live in Postgres. One backup strategy, one monitoring setup, one HA story. For teams at small-to-medium scale, this simplicity is valuable.
3. **SQL introspection.** Any SQL query works. "What's the average time in queue?" is a SQL query against `jobs`. Celery's introspection is through the Flower UI or custom code that talks to the broker.
4. **Security.** We pass handler names and JSON payloads. Celery defaults to pickled callables, which have a long history of RCE vulnerabilities in Python. Celery supports JSON serialization, but pickle is the historical default. Many production Celery deployments have pickle enabled for legacy reasons.

## What Celery does better

1. **Maturity.** Released 2009. Battle-tested. Knows every broker's weirdnesses. Our lab is toy scale.
2. **Ecosystem.** Flower, ProgressBar2 integrations, Django/Flask integrations, etc.
3. **Workflow primitives.** Chains/groups/chords are genuinely nice for the cases they fit.
4. **Configurability.** Almost every knob you'd want is a Celery config option.

## Takeaway

Reading Celery's docs with this map is concrete rather than abstract:

- When Celery talks about `visibility_timeout`, you know it's the lease.
- When Celery talks about `retry_backoff + retry_jitter`, you know it's the exponential-full-jitter strategy we implemented.
- When Celery talks about `acks_late=True`, it means "don't ack until after the task completes" — which is exactly how our `mark_succeeded` works after the handler returns.
- When Celery's SQL broker docs mention `SKIP LOCKED`, you know exactly what it's doing.

That's the whole payoff of this lab. Go read Celery's documentation and see how much of it feels boring. Boring is the right feeling — it means you've re-derived all the interesting bits.
