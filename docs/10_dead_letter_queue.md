# 10 — Dead letter queue

## The problem

A buggy handler that always raises will retry forever in a system without `max_attempts`. Even with `max_attempts`, the natural question is: **where does a job go when we've given up?**

The answer is the **dead letter queue** (DLQ). Literally: a special state (or a separate queue, depending on the system) where jobs that can't be processed end up, so:

- Workers stop trying them, freeing worker time for useful work.
- A human can come look at them later and diagnose.
- Nothing is silently dropped — "forgotten" is a worse failure than "loud."

## How this lab does it

DLQ is not a separate table. It is a **state value** on the same `jobs` table:

```
state = 'dead'
```

A job transitions to `dead` when either:

1. The handler raised `NonRetryable`, **or**
2. The handler raised a generic exception **and** `attempts >= max_attempts`.

The `last_error` column has the final exception message for debugging. See the `mark_dead` path in [app/queue/claim.py](../app/queue/claim.py).

## Inspecting dead jobs

The FastAPI app exposes two endpoints:

```
GET  /jobs/dead/list     # list recent dead jobs
POST /jobs/{id}/revive   # move a dead job back to pending, attempts=0
```

See [app/api/submit.py](../app/api/submit.py).

Typical workflow:

1. Alert fires: "DLQ count > 10."
2. Engineer inspects: `curl http://localhost:8000/jobs/dead/list | jq '.[0]'`.
3. Reads `last_error`. Realizes the payload was missing a field, or a downstream service returned a specific error consistently.
4. Fixes the root cause (deploy, data fix).
5. Revives affected jobs: `curl -X POST /jobs/<id>/revive`. They go back to `pending` with `attempts=0` and run fresh.

Or, if the job was pointless anyway, the engineer deletes it. Either way, the DLQ served its purpose: nothing silently lost, nothing retried forever.

## DLQ as subset of "failed"

Philosophically, a dead job is a failed job we gave up on. In Amazon SQS, the DLQ is a **separate queue**: when a message's `ReceiveCount` exceeds `maxReceiveCount`, it's moved (physically) to the DLQ you configured. In our DB-backed design, DLQ is just a state flag.

Both models are valid. The database-flag approach is operationally simpler — there's still one table, the row is still there, the `last_error` is right next to the other state — at the cost of mixing hot and cold data in one table (negligible at our scale, relevant if your DLQ grows to millions of rows).

## Alerting on DLQ depth

The most important ops metric from this whole lab is: **count of dead jobs trend over time.**

A healthy system has **a very low, slowly-growing DLQ** — a couple of one-off edge cases per day. An unhealthy system has a DLQ that's growing fast, or a DLQ with thousands of jobs in it.

Alerting rule at work:

> Alert if dead-job count has grown by more than N in the last M minutes.

Suggested PagerDuty-ish thresholds (wildly dependent on your job volume):

- **Page the on-call** if DLQ grew by 100 in the last 5 minutes.
- **Warning** if DLQ depth > 500 total.
- **Daily digest** lists the top handlers contributing to the DLQ.

Some implementations (Sidekiq) expose a UI with exactly this kind of visibility. For this lab, the simplest version is `python -m app.cli stats` or the `/stats` endpoint.

## DLQ runaway — the anti-pattern

If your DLQ has 10,000 jobs in it, you do **not** have a job problem. You have a **bug**. The job system is doing its job — it stopped retrying when retrying wasn't helping. Whoever's looking at the DLQ needs to fix the handler or the upstream data, not turn off the DLQ or raise max_attempts.

"Just make retry count bigger" is not the fix. If the handler fails at attempts=5, it'll fail at attempts=50 too. The DLQ is not a bucket to empty — it's an alarm.

## How other systems do it

**Amazon SQS.** First-class concept. You configure a DLQ on every queue with `maxReceiveCount=5` (or whatever). When a message's receive count exceeds the limit, SQS atomically moves it to the DLQ. Redrive policy lets you move DLQ messages back.

**Celery.** `task_reject_on_worker_lost=True` + a dead-letter exchange on RabbitMQ. More ceremony; less integrated. You configure DLQs per-queue, which feels brittle.

**Sidekiq.** The "Dead" tab in the UI. Default: keeps jobs in dead for **6 months** with a cap of **25,000**. Jobs exceeding either are dropped. The UI lets you retry or delete.

**River (Go), Oban (Elixir), pg-boss (Node.js).** All exactly like this lab: a state flag. Humans revive via UI or CLI.

## Exercise

```bash
# submit a handler that always raises, max attempts = 3, exponential backoff
python -m app.cli crash-test --mode raise --count 1 --max-attempts 3

# in another shell, watch the job
watch -n 1 'python -m app.cli stats'
```

You'll see `pending` → `running` → (backoff) → `pending` → ... → `dead` over 14-ish seconds (2 + 4 + 8 = 14 seconds for three backoffs, roughly).

Then:

```bash
curl http://localhost:8000/jobs/dead/list
curl -X POST http://localhost:8000/jobs/<id>/revive
```

Watch the job's `attempts` reset to 0 and execution begin again (where it will, of course, die again — but now at least you see the revive-and-reprocess loop work).

## Code pointer

- [app/queue/claim.py](../app/queue/claim.py) — `mark_dead` writes `state='dead'` under the lease_version CAS.
- [app/api/submit.py](../app/api/submit.py) — `GET /jobs/dead/list` and `POST /jobs/{id}/revive`.
- [app/workers/worker.py](../app/workers/worker.py) — `_finish_retry_or_dead` chooses retry vs dead based on `attempts vs max_attempts`.
