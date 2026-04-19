# 02 — Poll vs push

How does a worker discover there is work to do? There are exactly two answers, and the choice between them shows up everywhere in distributed systems.

## Poll

The worker asks the queue, on a loop:

```
while True:
    job = claim_one()
    if job is None:
        sleep(interval)
        continue
    run(job)
```

**Pros:** dead simple. No extra machinery. Worker and queue are loosely coupled — the queue doesn't need to know who's listening.

**Cons:**

- **Wasted work when idle.** If there are no jobs and you poll every second, you run 86,400 DB queries per day per worker that return nothing. With 20 workers, that's 1.7 million empty queries a day.
- **Latency when busy.** A job enqueued just after a worker polled waits up to a full interval before that worker notices. If your poll interval is 1 s, average detection latency is 0.5 s; 99th percentile is close to 1 s.

These two defects are in direct tension: shortening the interval improves latency but worsens idle cost. Lengthening it does the opposite.

## Push

The queue notifies workers the instant a job is available. Some channel exists — a TCP socket, a message bus, Postgres's `LISTEN/NOTIFY`, a WebSocket — over which the queue says "hey, there's work." Idle workers block on that channel.

**Pros:** near-zero idle cost. Sub-millisecond latency when a job arrives.

**Cons:**

- **Queue must know its listeners.** The channel is a long-lived connection or subscription. If a listener disconnects, the queue must handle that.
- **Missed notifications.** Networks drop packets. A listener that's restarting misses any notification that arrives during the restart window. If the system's correctness depends on never missing a notification, it's fragile.

## This lab's answer: both

We use **poll as the correctness mechanism** and **push as the latency optimization**.

- A worker's main loop is a poll. If it finds a job, great — run it. If not, don't immediately poll again: wait for either (a) a Postgres `NOTIFY` on the `jobs_new` channel, or (b) the poll interval to elapse — whichever happens first. Then poll again.
- Producers `NOTIFY jobs_new, '<queue_name>'` after their enqueue transaction commits.

When things are healthy, a worker is typically woken by the NOTIFY within a few milliseconds of the enqueue — near-zero latency, near-zero idle cost. When a NOTIFY is missed (worker restart, listener disconnect, notification buffer overflow), the next poll picks up the job anyway. **Correctness does not depend on the notifications arriving — only latency does.**

This combination is a general pattern. Keep it in mind:

> *If a push mechanism can miss deliveries, back it with a poll as a safety net. The poll is the truth; the push is the optimization.*

See [12_listen_notify.md](12_listen_notify.md) for the Postgres-specific mechanics.

## This pattern is everywhere

You will see poll/push choices in almost every networked system:

| System | Poll | Push |
|---|---|---|
| HTTP | Client refreshes every N seconds | WebSocket / Server-Sent Events |
| DNS | TTL-based re-resolution | "push DNS" with DNS UPDATE / NOTIFY |
| Database replication | Periodic snapshot compare | WAL streaming / CDC |
| Email | IMAP poll | IMAP IDLE |
| Mobile push notifications | App polls on launch | APNs / FCM |
| CI | Webhook every N seconds | GitHub webhook |
| Kubernetes | Reconcile loops | Watch endpoints |

Kubernetes is a particularly interesting case: it *uses both*. The controller-manager has watch subscriptions (push) but also runs full re-sync loops (poll) every N minutes. The re-sync exists precisely because watches can drop events.

## Implementation tradeoff in this lab

- **Worker with LISTEN/NOTIFY on (default).** Enqueue → notification → worker wakes in milliseconds. Idle DB load: one query per poll interval when no NOTIFY arrives, essentially zero otherwise.
- **Worker with `--no-listen`.** Pure polling. Useful for demoing the polling-only behavior and for comparing latency.

Run the comparison from [docs/testing.md](testing.md) scenario 8.

## Code pointer

- [app/workers/worker.py](../app/workers/worker.py) — the `Worker.run` loop, showing both the polling tick and the optional `NotifyListener.wait()`.
- [app/queue/notify.py](../app/queue/notify.py) — dedicated asyncpg connection for `LISTEN`.
