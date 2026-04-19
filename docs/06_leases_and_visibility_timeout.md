# 06 — Leases (aka "visibility timeout")

In [03_job_state_machine.md](03_job_state_machine.md) we hinted at a bug: a worker enters `running`, finishes the handler, is about to mark `succeeded`, and dies. The row is `running` forever. Nobody rescues it. The job has been effectively lost.

A **lease** fixes that.

## Definition

When a worker claims a job, it doesn't just say "this is mine." It says "this is mine **for the next N seconds.**" After N seconds, if the worker has not signaled completion (either `succeeded` or `dead` or a retry reschedule), another process is allowed to assume the worker is gone and take the job back.

In our schema:

```
state         = 'running'
leased_until  = now() + 60 seconds
leased_by     = 'worker-hostname-pid-hash'
lease_version = N
```

The claim query sets these fields atomically (see [04_naive_polling_fails.md](04_naive_polling_fails.md)). The finish query tries to transition the row out of `running`, but does so under a compare-and-swap on `lease_version`.

The **reaper** ([04_reaper.md equivalent section, implemented in app/workers/reaper.py](../app/workers/reaper.py)) periodically runs:

```sql
UPDATE jobs
SET state='pending', leased_until=NULL, leased_by=NULL,
    lease_version = lease_version + 1
WHERE state='running' AND leased_until < now() - grace;
```

Any job whose lease has expired (plus a grace period — see below) gets moved back to `pending` so another worker can claim it. The `lease_version` bump is what makes the original (possibly still-alive-but-silent) worker's finish query fail: its CAS on the old lease_version no longer matches.

## Where the name "visibility timeout" comes from

Amazon SQS popularized the term. In SQS, a message that a consumer reads becomes **invisible to other consumers for N seconds** — hence, *visibility timeout*. If the consumer deletes the message in those N seconds, it's gone. If not, it reappears.

Same concept. Different wording. The older term is "lease," borrowed from distributed systems papers where a leader's right to be leader is granted for a bounded time.

You will see this identical pattern in:
- **SQS** — visibility timeout.
- **Google Pub/Sub** — ack deadline.
- **Azure Service Bus** — lock duration.
- **Kafka consumer groups** — session timeout + heartbeat.
- **Celery with SQS broker** — `visibility_timeout` config.
- **Any Raft implementation** — the lease the leader holds to serve linearizable reads.

## Why a lease instead of "worker reports when it's done"

The design question driving the lease is: **what if the worker never reports anything?**

A worker could fail to report because:

- Hardware died. Power yanked. Disk caught fire (literally has happened). Mainboard fault.
- Kubernetes evicted the pod. Cloud provider rebooted the VM. OOM-killer picked the process.
- Network partitioned between the worker and the DB. The worker is alive, trying to write its finish update, but the TCP connection is dead.
- Garbage-collection pause or scheduler starvation — the worker process is alive but hasn't gotten CPU time in minutes.
- `kill -9`.

In every case, the worker will not be heard from. If the system's recovery depends on hearing from the worker — you never recover.

The design constraint is: **the system must be correct even if a given worker is never heard from again.** Lease-with-reaper satisfies that. The worker says nothing → lease expires → reaper reclaims → another worker runs the job.

## Choosing the lease duration

This is a tradeoff.

| lease too short | lease too long |
|---|---|
| Healthy-but-slow handlers get their job stolen mid-execution. The reaper requeues it. Another worker picks it up. The original finishes its 70-second handler, tries to mark succeeded, gets rejected (lease_version CAS fails). Meanwhile the second worker ran the same handler — **double execution**. Observable as "why did this email go out twice?" | Crashed worker's job sits in `running` for the full lease before anyone rescues it. A 10-minute lease means 10 minutes of user-visible delay on work that was already done. |

Rule of thumb: set the lease to roughly **2×–5× the 99th-percentile handler runtime**.

In this lab, default lease = 60 seconds (in [.env.example](../.env.example) as `DEFAULT_LEASE_SECONDS=60`). Handlers that realistically run much longer than 60 seconds should:

1. Override the lease via `@register("name", lease_seconds=600)`, OR
2. Enable heartbeating ([11_heartbeats_vs_leases.md](11_heartbeats_vs_leases.md)) to extend the lease while they run.

## Grace period in the reaper

Even with synchronized clocks (which you don't have — [NTP isn't perfect](https://en.wikipedia.org/wiki/Network_Time_Protocol), especially on VMs), the moment `leased_until = now()` is ambiguous:

- Worker A is about to commit its finish update at T = 60.0 seconds (lease ends at 60).
- Reaper runs at T = 60.0001, sees `leased_until < now()`, reclaims.
- Worker A's commit lands at T = 60.002, gets rejected by the CAS (good — the lease_version already changed).
- Another worker picks up the "reclaimed" job and runs it.

This is the correct behavior (no data loss, no state-machine violation), but it's wasteful — the first worker did the work, it just couldn't commit the result in time. A **grace period** in the reaper avoids this by requiring `leased_until < now() - grace`:

```sql
WHERE state='running' AND leased_until < now() - interval '5 seconds';
```

5 seconds in this lab; tunable via `REAPER_GRACE_SECONDS`. In production, align it with your clock-skew budget and network round-trip time.

## Lease renewal (handler-driven)

Some handlers are genuinely long — a report generator might run for 10 minutes. Rather than making every handler's max timeout the lease duration (which bloats the "crashed worker wait" for everyone), allow long handlers to **renew** their lease periodically:

```python
@register("slow", lease_seconds=10)
async def slow(payload, ctx):
    for chunk in big_dataset:
        process(chunk)
        await ctx.renew_lease()   # bumps leased_until to now() + lease_seconds
```

In this lab, `ctx.renew_lease` is optional — handlers that don't need it simply ignore it. See [app/workers/worker.py](../app/workers/worker.py) for how the worker wires it up.

## The implicit-heartbeat alternative

Instead of asking the handler to call `renew_lease()`, the worker itself can spawn a background task that renews the lease every N seconds while the handler runs:

```
handler_task  = start user's coroutine
heartbeat_task = every 15s: renew_lease(job_id, lease_version)
await handler_task  -> if raises, cancel heartbeat_task
                    -> if succeeds, cancel heartbeat_task
```

This is what most mature systems do. Pros: handler code doesn't need to know about the lease. Cons: even a stuck handler keeps heartbeating, so a *work-not-progressing* failure gets missed (the worker is alive, the lease keeps extending, but nothing useful is happening).

See [11_heartbeats_vs_leases.md](11_heartbeats_vs_leases.md) for a full comparison. This lab implements implicit heartbeats for handlers that declare a `lease_seconds`, in [app/workers/worker.py](../app/workers/worker.py).

## The dangerous race: slow handler + expired lease

Scenario: lease = 60 s. Handler is doing a 70 s operation, no heartbeat.

```
T=0    Worker A claims J  (leased_until = 60, lease_version = 1)
T=0    Worker A runs handler
T=60   lease expires (still running)
T=65   reaper runs, sees leased_until < now() - 5s grace, requeues:
       (state=pending, lease_version = 2)
T=66   Worker B claims J  (leased_until = 126, lease_version = 3)
T=66   Worker B runs handler
T=70   Worker A's handler completes, tries to mark succeeded:
       UPDATE ... WHERE id=J AND lease_version = 1
       -> no rows updated (lease_version is now 3). Good — we rejected the stale update.
T=71   Worker A logs "stale succeed on job=J (lease lost)"
T=136  Worker B's handler completes, marks succeeded.
```

The job was run **twice**. That's at-least-once delivery for you — see [13_delivery_semantics.md](13_delivery_semantics.md). The fix is not to stop this from happening (you can't, in general); the fix is to make handlers idempotent ([09_idempotency.md](09_idempotency.md)) so double-execution is a no-op on the second run.

The *wrong* fix is to not use CAS on lease_version. Then Worker A's late update would overwrite Worker B's in-progress state, and you'd get arbitrary-bad interleavings.

## Diagram: lease lifecycle with a crash

```
T=0    Worker A claims job J       leased_until = 60, state=running
T=15   Worker A starts work
T=30   Worker A's host kill -9'd   (row still in running, lease_version = 1)
T=60   lease expires               (row untouched; state=running)
T=65   Reaper runs                 UPDATE where leased_until < now()-5s
                                    state=pending, lease_version = 2
T=66   Worker B claims J           leased_until = 126, lease_version = 3
T=68   Worker B finishes           mark_succeeded checks lease_version=3 -> updates.
                                    state=succeeded.
```

## Code pointer

- [app/models/job.py](../app/models/job.py) — the `leased_until`, `leased_by`, `lease_version` columns.
- [app/queue/claim.py](../app/queue/claim.py) — the claim sets the lease; all `mark_*` functions CAS on `lease_version`.
- [app/workers/reaper.py](../app/workers/reaper.py) — the reaper's single SQL statement uses `grace`.
- [app/workers/worker.py](../app/workers/worker.py) — `_heartbeat_loop` for handlers declaring long lease.

## Exercise

1. Start a worker and the reaper.
2. `python -m app.cli submit slow --payload '{"duration":40,"step":2}'` — a handler that prints progress and renews its own lease.
3. In `psql`: `SELECT id, state, leased_until, now() AT TIME ZONE 'UTC' FROM jobs ORDER BY created_at DESC LIMIT 1;` in a loop. Watch `leased_until` bump forward as the handler renews.
4. `kill -9` the worker halfway through. Watch the reaper requeue the job ~5 seconds after the next `leased_until` elapses. Start a new worker; job runs to completion (you'll observe attempts=2).
