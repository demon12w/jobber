# 07 — Worker crashes

"Worker crashes" is a single phrase that covers five meaningfully different failures. Getting them straight is how you avoid patching individual symptoms and instead design for the invariant.

## The taxonomy

### 1. Handler exception

The handler function raised. The worker process is alive. It catches the exception, decides retry-or-dead, and writes the appropriate row update.

```python
try:
    await handler(payload, ctx)
except NonRetryable as e:
    await mark_dead(...)
except Exception as e:
    if attempts < max_attempts:
        delay = compute_delay(strategy, attempts)
        await mark_retry(..., delay_seconds=delay)
    else:
        await mark_dead(...)
```

Nothing unusual. See [app/workers/worker.py](../app/workers/worker.py).

### 2. Worker process death

Segfault, OOM-killer, `kill -9`, `os._exit(1)`. The worker process disappears. The operating system closes the DB connection. The `jobs` row is left in `state='running'`, with the lease still set.

From the database's perspective, this is indistinguishable from case 4 below ("worker stuck") — and correctly so, the DB does not need to know. The reaper sees `leased_until < now() - grace` and moves the row back to `pending`.

### 3. Worker host death

The whole machine loses power. Network cable unplugged. Cloud VM evicted. Same as case 2 from the DB's standpoint — the connection dies, the row sits, the reaper cleans up.

### 4. Worker stuck

The worker process is alive, the OS sees it running, but it's making no progress. Possible causes:

- Infinite loop (unintentional `while True` without `break`).
- Deadlock between two locks the handler acquired.
- Blocked on an I/O call to a downstream service that will never respond (or has a too-generous timeout).
- Really long GC pause.
- Stuck in a C extension that doesn't release the GIL.

From the DB's perspective: the row is `running`, the lease eventually expires, the reaper reclaims. **Why leases, not heartbeats alone:** a stuck worker could still send heartbeats if the heartbeat ran in a separate thread. The fact that the handler isn't making progress would be hidden. A plain lease without automatic renewal *cannot* be fooled by a stuck worker — the lease expiry is absolute. Heartbeat-driven leases are valuable but need to know the difference between "process alive" (yes) and "handler making progress" (possibly no).

### 5. Worker network partition mid-job

This is the subtle one. The handler ran successfully. The worker is now trying to write `UPDATE jobs SET state='succeeded'`. But the network to the DB is down. The connection hangs. Meanwhile the lease expires; the reaper reclaims; a second worker re-runs the job. Eventually network comes back, the first worker's UPDATE is rejected (CAS on `lease_version`), the worker logs "stale success."

The job ran **twice**. That's at-least-once delivery, it is by design, and the solution is not "try harder to avoid it" — it's to make handlers idempotent ([09_idempotency.md](09_idempotency.md)).

## The invariant we commit to

Whatever happens to any individual worker, the `jobs` table satisfies:

> **No `pending` job is ever lost. No `running` job is stuck forever. Every job eventually reaches `succeeded` or `dead`.**

Translating that into the mechanics:

- **Durability.** The `jobs` row was committed by the producer. If the producer commits, the job exists. If the producer crashes before committing, the job never existed.
- **Progress.** `running` jobs whose workers are silent are reaped back to `pending`. A `pending` job with `run_at <= now()` is always claimable by any worker.
- **Termination.** `max_attempts` is a finite integer. After N attempts, the job goes to `dead` and is not retried. It cannot loop forever.

These three properties together mean the queue is always making progress or concluding, never stuck.

## Why the reaper is a separate process

If the reaper ran as a thread inside each worker process:

- When a worker process crashes, its reaper crashes with it. The crashed worker's own lease is still out there — and nobody is around to release it (the *other* workers' reapers don't know about it... wait, they do, because the reaper just queries the DB. OK that would work.)
- But: what if the entire worker **pool** crashes at once (a bad deploy, a shared dependency going down)? Every reaper dies with every worker. No process on earth is now running the recovery SQL.

Running the reaper as a **dedicated, separate process** — often two of them for HA — means the recovery path exists independently of the work path. The recovery SQL is idempotent (the `WHERE state='running'` narrows on each call), so two reapers racing is fine.

In production, deploy the reaper as its own k8s Deployment / systemd service / whatever. **Not a thread inside the worker.** In this lab, `python -m app.cli reaper` runs it as its own process.

## What happens under Kubernetes

When k8s wants a pod gone:

1. Sends `SIGTERM`.
2. Waits `terminationGracePeriodSeconds` (default **30 seconds**).
3. If the pod hasn't exited, sends `SIGKILL`.

For a well-behaved worker, the correct response to SIGTERM is:

1. **Stop taking new claims.** Set a flag; the main loop sees it and stops calling `claim_one()`.
2. **Let the current job finish.** Give it up to `terminationGracePeriodSeconds` minus a margin.
3. **If the job won't finish in time**, proactively **release the lease**: `UPDATE jobs SET leased_until = now(), lease_version = lease_version + 1 WHERE id = :current`. This makes the job immediately available for another worker to pick up, instead of waiting for the full lease to expire after you're dead.
4. Exit cleanly.

This lab's worker handles (1) via the `_stop` event (see [app/workers/worker.py](../app/workers/worker.py)), and implements (2) implicitly: the main loop finishes the current `_tick()` before checking `_stop` again. (3) is an optimization we haven't implemented — it would be a good exercise.

## Running through each failure mode

Start two workers and the reaper:

```bash
# terminal 1
python -m app.cli reaper

# terminal 2
python -m app.cli worker

# terminal 3
python -m app.cli worker
```

Then:

### Exercise A — handler raises

```bash
python -m app.cli crash-test --mode raise --count 3 --max-attempts 3
```

Observe: each job tries 3 times with exponential backoff, then lands in `dead`. Standard retry path.

### Exercise B — worker hard-exits mid-job

```bash
python -m app.cli crash-test --mode exit --count 1 --max-attempts 3
```

The handler calls `os._exit(1)` — one of your workers disappears immediately. The job sits in `running` until reaper grace + lease interval, then is requeued. The other worker picks it up. (If you set `mode=exit` again, that worker dies too — rinse, repeat, attempts counter climbs, eventually `dead`.)

### Exercise C — handler overruns the lease

```bash
python -m app.cli crash-test --mode timeout --sleep 120 --max-attempts 2
```

Lease is 60s. Handler sleeps 120s. The worker's asyncio timeout (set to `lease - 2s`) cancels the handler at ~58s; the cancellation is treated as an exception; the job is rescheduled for retry.

### Exercise D — simulate pool death

Start 3 workers + 1 reaper. Submit 50 `slow` jobs (40 seconds each). `kill -9 %1 %2 %3` on all three workers. Wait. The reaper eventually requeues all in-flight jobs. Start a new worker; it finishes them.

## Code pointer

- [app/workers/worker.py](../app/workers/worker.py) — `Worker.request_stop` handler for SIGTERM/SIGINT.
- [app/workers/reaper.py](../app/workers/reaper.py) — the independent recovery process.
- [app/queue/claim.py](../app/queue/claim.py) — every `mark_*` CAS on `lease_version` prevents stale updates from late workers.

## Reading list

- [Kubernetes documentation — pod lifecycle](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/) — the SIGTERM → SIGKILL flow.
- [Google SRE Book, chapter on graceful degradation](https://sre.google/sre-book/handling-overload/) — broader pattern of graceful shutdown.
