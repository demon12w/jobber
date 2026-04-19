# 11 — Heartbeats vs long leases

Both are answers to the same question: **how long does a worker get to be silent before we assume it's dead?**

## Two philosophies

### Long lease

One upfront commitment. "You have 60 seconds. After that, your lease is dead." No communication during the work.

```
T=0   claim: leased_until = 60
T=30  handler working (no update)
T=58  handler finishes, marks succeeded.
```

Simple. Two DB writes per job (claim + finish). If the handler is fast (a few seconds), this is fine.

What breaks: handlers that legitimately run longer than the lease. If you set the lease high enough to cover the slowest handler (say, 600 seconds), then a **crashed** worker's fast job is also stuck for 600 seconds.

### Short lease + heartbeat

A stream of reassurances. The worker says "I'm still here" every N seconds by bumping `leased_until` in the DB. If it stops saying so for longer than the heartbeat interval (plus some slack), it's assumed dead.

```
T=0   claim: leased_until = 30
T=10  heartbeat: leased_until = 40
T=20  heartbeat: leased_until = 50
T=30  heartbeat: leased_until = 60
T=40  heartbeat: leased_until = 70
T=50  heartbeat: leased_until = 80
T=55  handler finishes, marks succeeded.
```

Many more DB writes per job, but recovery time on a crash is **one heartbeat interval + grace**, not one full lease.

## The tradeoff in one table

|  | Long lease | Short lease + heartbeat |
|---|---|---|
| Recovery time on crash | ~lease duration (e.g., 60s) | ~heartbeat interval (e.g., 15s) |
| DB writes per job | 2 (claim + finish) | 2 + one per heartbeat (5–20+) |
| Complexity | simple: worker just runs the handler | two coroutines must coordinate |
| Reaction to stuck-but-alive workers | lease expires; reaper reclaims | lease keeps extending; job is "stuck forever" unless another mechanism notices |
| Good for | fast, mostly-uniform handlers | long-running or variable-duration handlers |

## Recovery latency vs DB cost

If your handlers run for **1–5 seconds**, set lease = 30s and forget heartbeats entirely. A crash recovers in 30s. That's fine for almost anything.

If handlers run for **30 seconds to several minutes**, the lease-only model forces you to choose: either very long lease (slow crash recovery) or risking handler overrun. Heartbeats solve this: lease = 60s, heartbeat interval = 15s, handlers can run as long as they like while heartbeating, crashed workers recover in 15-20 seconds.

If handlers run for **hours** (data-warehouse jobs, ML training), heartbeats are basically mandatory. Think of Temporal's design — long-running workflows that heartbeat frequently.

## The stuck-but-alive edge case

This is the only edge case where long-lease wins over heartbeat:

Worker process is alive. OS thinks it's fine. Heartbeat thread is scheduled and running. But the handler itself is **deadlocked** or **stuck in an infinite I/O wait** — making no progress. With heartbeats, the lease extends indefinitely and nothing notices that work isn't happening.

With a plain long lease, the lease eventually expires and the reaper reclaims the job. The stuck worker is eventually killed (by OS monitoring, ops alert, or a human) — but in the meantime at least *some* other worker is re-running the job, making forward progress.

**Solution inside the handler:** explicitly time out downstream calls. The heartbeat is for *process liveness*, not *work progress*. Your handler's `httpx` calls need their own timeout (never rely on default "no timeout"), your DB calls need statement timeouts, etc.

Rule of thumb: **heartbeat = "I am still alive." The handler's own timeouts = "I am still making progress."**

## What real systems do

| System | Mechanism |
|---|---|
| **Celery + SQS broker** | long `visibility_timeout`, no heartbeat; worker-level `task_time_limit` as the kill switch |
| **Celery + Redis broker** | `visibility_timeout` as before; no true heartbeat either |
| **Sidekiq** | Process-level heartbeat (every 5s, `processes` Redis key); job-level is long lease based on `timeout:` option |
| **Temporal** | Heartbeats mandatory for "activities" (their long-running tasks); explicit heartbeat API |
| **River (Go)** | Periodic lease extension while a job runs (heartbeat-style) |
| **pg-boss (Node.js)** | Periodic "expireMinutes" with no heartbeat; you pick a lease that comfortably covers your handlers |
| **Oban (Elixir)** | No heartbeat; BEAM VM supervision assumes per-process durability |

## Coordination trap

The most subtle bug in the heartbeat model: **the heartbeat task and the handler task must coordinate.**

Imagine:

1. Worker A claims job J. `lease_version = 1`.
2. Handler starts. Heartbeat task starts.
3. Something goes wrong for 30 seconds — heartbeat task is starved, network blip, doesn't fire.
4. Lease expires. Reaper reclaims. `lease_version = 2`. State goes back to pending.
5. Worker B claims J. `lease_version = 3`. Handler starts running for Worker B.
6. Worker A's heartbeat task wakes up after 30 seconds and tries to `UPDATE jobs SET leased_until = now() + 60 WHERE id = J`.

Without the CAS on `lease_version`, step 6 **overwrites Worker B's lease** and now two workers think they own the job. Chaos.

The fix: every heartbeat UPDATE is `... WHERE id = J AND lease_version = :expected_version`. If the version no longer matches, the UPDATE is a no-op. The heartbeat observes "0 rows updated" and bails — Worker A's copy of the handler should also stop, because continuing to do work is wasted. In this lab: see `_heartbeat_loop` in [app/workers/worker.py](../app/workers/worker.py), which logs "heartbeat lost" when the CAS fails.

A further refinement is to **propagate the failure into the handler task**: use a `TaskGroup` or an `asyncio.Event` the handler can check, so the handler stops doing work as soon as the heartbeat notices the lease was stolen. We don't do that aggressively in this lab, because handlers making forward progress are cheap — let them finish and reject the success update via lease_version CAS.

## Which this lab chose

This lab uses both. The default is **long lease, no heartbeat** (2 DB writes per job). Handlers that register with `lease_seconds=<N>` opt into **implicit heartbeat** — the worker spawns a background heartbeat task that bumps the lease every `heartbeat_interval` seconds while the handler runs.

See:

- [app/handlers/slow.py](../app/handlers/slow.py) — declares `lease_seconds=10`. The worker heartbeats it automatically.
- [app/workers/worker.py](../app/workers/worker.py) — `_heartbeat_loop` coroutine, wired up in `_tick`.

The handler can also call `ctx.renew_lease()` manually for finer-grained control — useful when the handler has natural "checkpoint" moments.

## Exercise — long lease breaks without heartbeat

```bash
# 1. Edit app/handlers/slow.py: remove lease_seconds=10. Now slow handler uses the default 60s lease but can run 30-60s.
# 2. Submit slow --payload '{"duration":80,"step":5}'
# 3. Watch: handler runs for 80s, lease expires at 60s, reaper reclaims at 65s,
#    a second worker starts running the same job, original worker's finish fails CAS.
```

Then:

```bash
# 1. Restore lease_seconds=10 on slow.py. Heartbeat is now active.
# 2. Re-submit the same 80-second handler.
# 3. Watch: leased_until bumps every 5 seconds (because heartbeat_interval = min(15, 10/2) = 5s).
#    Handler completes once. Job succeeds.
```

## Code pointer

- [app/workers/worker.py](../app/workers/worker.py) — `_heartbeat_loop`, the coordination with the main handler coroutine, cancellation on handler completion.
- [app/queue/claim.py](../app/queue/claim.py) — `renew_lease` with `WHERE id = :id AND lease_version = :lease_version`.
- [app/handlers/slow.py](../app/handlers/slow.py) — example handler that opts into heartbeat.
