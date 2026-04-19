# 01 — Why job queues exist

## The synchronous-request problem

A web server receives `POST /signup`. The handler must do five things:

| Step | Work | Time |
|---|---|---|
| 1 | Insert the `users` row in the DB | 20 ms |
| 2 | Call the email provider's API to send the welcome mail | ~2,000 ms |
| 3 | Call the workspace service to provision a default workspace | ~800 ms |
| 4 | Insert a row into the `digest_enrollments` table | 50 ms |
| 5 | Return `201 Created` to the browser | (depends on 1-4) |

If you do all five inline, the user's browser waits ~**2,870 ms** for the response. That's terrible. For a signup, 300 ms already feels slow; 2.8 seconds is a bounce.

### Three things that are wrong, not just one

People usually say "emails are slow, move them to the background." That's only the first of three problems. All three matter:

**1. Latency coupling.** The user waits for the sum of everything that happens before the response is returned. Many of those things are not things the user is waiting *for* in any real sense — they just happen to be in the same function. The email provider's 2-second call adds to a latency budget the user never asked to fund.

**2. Failure coupling.** If SendGrid is down, the `requests.post` call raises, and the signup handler's try/except has a choice: crash the whole signup (return 500, even though the user row was written) or swallow the error (the user exists but gets no welcome email and nobody knows). Both are bad. The root problem is that signup and email delivery have been **coupled into the same success condition**, even though they shouldn't be. A signup is successful the moment the user row is written. Everything else is downstream.

**3. Retry complexity.** Say step 2 fails. Do we undo step 1? Do we try step 3 anyway? If step 3 fails, do we undo the email that did get sent? This is the [saga pattern](https://en.wikipedia.org/wiki/Saga_%28computing%29), and the naive way to handle it in a request handler is a pile of try/except/if/undo that is impossible to read and almost always wrong. Every new side effect adds a new failure-mode cross-product; after four of them you have 16 cases to reason about.

## The fix: defer the side effects

Rewrite the handler:

```
POST /signup:
  1. INSERT users row
  4. INSERT digest_enrollments row
  enqueue "send_welcome_email"        (a row in a jobs table)
  enqueue "provision_workspace"        (a row in a jobs table)
  return 201 Created
```

Response latency drops from ~2,870 ms to ~70 ms. Steps 2 and 3 will happen — but later, in a separate process, with their own retries and their own logging. The signup endpoint's single success condition is now "did the user row commit?" — yes or no.

This is the job-queue pattern.

## What a "job" actually is

Formally, a job is a triple:

```
(handler_name, payload, policy)
```

- **handler_name** — a string that names the Python function to run. Not the function itself. We pass the name (`"send_welcome_email"`) and a registry maps name → coroutine. Passing names instead of pickled callables is a deliberate choice; see the security/refactoring discussion in [15_celery_comparison.md](15_celery_comparison.md).
- **payload** — a JSON blob of inputs. `{"user_id": 42}`, not the `User` object.
- **policy** — how to run it: what queue to put it on, when it's allowed to run (`run_at`), how many times to retry before giving up (`max_attempts`), what the priority is, and so on.

A job is **not** the function. It's a *pointer to* the function, plus enough information to run it and to decide what to do if it fails.

## Why not just a cron job?

Cron fires a command on a wall-clock schedule — "every 5 minutes," "at 3 AM daily." It has no notion of queued work. It can't:

- React to an event ("the user just signed up, send their email now").
- Handle bursty load (if 10,000 signups arrive in one minute, you need 10,000 email sends, not one cron tick).
- Retry. If cron's command fails, the failure is logged and the next tick runs fresh.
- Scale. Cron runs on one host.

Cron and queues are complementary. A cron job is a perfectly reasonable way to *produce* periodic jobs for a queue (this is what Celery Beat does). But cron is not a queue.

## Why not just a background thread?

A background thread in the web server works for the demo and breaks in production:

- **Dies with the process.** `kill -9 gunicorn` and any in-flight background thread is gone along with whatever job it was doing. Nothing persists.
- **Doesn't scale past one machine.** If you have 4 web servers, each has its own threads, with no coordination. There's no way to say "run this job on whichever worker is free" — the thread runs on the same box that accepted the request.
- **Can't survive a restart.** Every deploy loses every in-flight background job.
- **No retries.** If the thread fails, the exception is logged and dropped.
- **No rate limiting across the pool.** If 100 users sign up in the same second, you spawn 100 threads trying to hit the same email API — classic thundering herd.

The job queue fixes all of these in one design: state lives in the database, workers are separate processes (can run on separate machines, can be scaled horizontally), and every operation on the `jobs` table is a durable, visible step.

## How this connects to HTTP idempotency

A `POST /signup` endpoint that triggers a welcome email has **two independent idempotency questions**:

1. **API layer.** If the client retries the POST (network flake, browser refresh, mobile app offline queue), does creating two users with the same email address happen? The API must guard against that — typically with a unique constraint on `email`, or with an explicit `Idempotency-Key` header.
2. **Job layer.** If the job queue runs the `send_welcome_email` job twice (because the first worker crashed mid-send, because the reaper requeued it), does the user get two welcome emails? The *job handler* must be written to guard against that.

These are not the same property and solving one does not solve the other. Both matter. See [09_idempotency.md](09_idempotency.md) for the job-handler side.

## The three actors — a sequence diagram

```
time
 |
 0ms  BROWSER --> POST /signup --> SERVER
 |                                    |
10ms |                              INSERT users
 |                                    |
20ms |                              INSERT digest_enrollments
 |                                    |
30ms |                              INSERT jobs (send_welcome_email)    <- the enqueue
 |                                    |
40ms |                              INSERT jobs (provision_workspace)
 |                                    |
70ms BROWSER <-- 201 Created -----+
 |
 |    meanwhile, on a separate worker process:
 |
3s   WORKER: "give me a job"                 --> DB
 |   WORKER: <--- here is send_welcome_email
 |   WORKER: calls SendGrid... 2 seconds...
5s   WORKER: marks job succeeded
 |
6s   WORKER: "give me a job"                 --> DB
 |   WORKER: <--- here is provision_workspace
 |   WORKER: provisions... 800 ms...
6.8s WORKER: marks job succeeded
```

The user-facing response returned at 70 ms. The actual work completed at 6.8 seconds. If SendGrid had been down, the user would still have seen 201 at 70 ms, the `send_welcome_email` job would have gone to `failed`, been retried, and either eventually succeeded or ended up in the [dead letter queue](10_dead_letter_queue.md) for a human to look at.

## Code pointer

- [app/api/submit.py](../app/api/submit.py) — the `POST /jobs` endpoint.
- [app/queue/enqueue.py](../app/queue/enqueue.py) — the `enqueue()` function.
- [app/models/job.py](../app/models/job.py) — the `jobs` table definition.

## Exercise

1. Start the API (`python -m app.cli api`) and a worker (`python -m app.cli worker`).
2. In another shell, `curl -X POST localhost:8000/jobs -H 'Content-Type: application/json' -d '{"handler":"send_email","payload":{"to":"a@b.com","subject":"hi"}}'`.
3. Observe the 201 response returning in milliseconds.
4. Watch the worker's stdout: 200 ms later, it prints the `[send_email]` line. The user is not blocked on that 200 ms.
