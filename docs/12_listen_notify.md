# 12 — Postgres `LISTEN` / `NOTIFY`

How we turn polling into push — with the poll still there as a safety net.

## The problem with pure polling

A worker's idle loop looks like this:

```python
while True:
    job = await claim_one(...)
    if job is None:
        await asyncio.sleep(POLL_INTERVAL)
        continue
    await run_handler(job)
```

Two bad properties:

1. **Wasted DB queries when idle.** Every `POLL_INTERVAL` seconds, each worker runs the claim query even if nothing's enqueued. Ten workers polling every 1 second → 864k empty claim queries per day.
2. **Latency when busy.** A job enqueued right after a worker's poll waits up to `POLL_INTERVAL` seconds to be noticed.

Shortening the interval trades (2) for worse (1). Lengthening it does the opposite. Either way, one dimension suffers.

## The Postgres feature

`LISTEN` / `NOTIFY` is Postgres's built-in pub/sub. Commands:

```sql
-- subscriber side (on a long-lived connection):
LISTEN jobs_new;

-- publisher side:
NOTIFY jobs_new, 'default';
```

Any session that has `LISTEN`ed to `jobs_new` will receive the payload `'default'` the next time it polls its connection (which asyncpg does automatically when you use `add_listener`).

The channel name is arbitrary (we use `jobs_new`). The payload is a string of up to about 7.8 KB after encoding — plenty for a queue name or a job id, not enough for a full job payload.

## Using it in our worker

In [app/queue/notify.py](../app/queue/notify.py): the `NotifyListener` class opens a **dedicated asyncpg connection** (not a SQLAlchemy pool connection — more on this below), calls `LISTEN jobs_new`, and sets an `asyncio.Event` whenever a notification for one of the worker's queues arrives.

The worker's main loop, in [app/workers/worker.py](../app/workers/worker.py):

```python
while not self._stop.is_set():
    ran = await self._tick()           # claim + run one job
    if self._stop.is_set():
        break
    if not ran:
        # the queue was empty. Wait for NOTIFY or poll interval.
        await self._listener.wait(timeout=POLL_INTERVAL_SECONDS)
```

When a new job is enqueued:

1. The producer does `INSERT INTO jobs ...` followed by `NOTIFY jobs_new, 'default'` in the same transaction (see `submit_job` in [app/api/submit.py](../app/api/submit.py), and `cli.submit` in [app/cli.py](../app/cli.py)).
2. Transaction commits.
3. All sessions with `LISTEN jobs_new` receive the notification within milliseconds.
4. The asyncio Event fires; the worker's `.wait()` returns `True`; the worker loops and calls `claim_one()`.

Latency from enqueue to claim is typically **2–10 ms** — vs. up to a full poll interval without LISTEN/NOTIFY.

## Why NOTIFY is transactional

A subtle and important property: **notifications are delivered only after the notifying transaction commits.** In your producer:

```sql
BEGIN;
INSERT INTO jobs (...) VALUES (...);
NOTIFY jobs_new, 'default';
COMMIT;
```

The listener will never receive the notification before the INSERT is visible. This is the correct semantics — you don't want a worker to try to claim a job that isn't yet visible to its own SELECT.

If the transaction rolls back, the `NOTIFY` is dropped. No listener hears about a job that was never actually committed.

This is why in our code the enqueue function runs in the same `session_scope()` as the `notify_new_job()` call — they commit together or not at all.

## Why `LISTEN/NOTIFY` is not a correctness mechanism

Three reasons a worker can miss notifications:

1. **Worker restart.** If the worker is restarting when the notification fires, it's not listening at that instant. The notification is gone.
2. **Listener connection drop.** Long-lived TCP connections drop eventually. If the listener reconnects, it missed anything in the gap.
3. **Notification buffer overflow.** Postgres buffers notifications per session. Under a burst with slow consumers, the buffer can fill and notifications are lost. [Docs](https://www.postgresql.org/docs/current/sql-notify.html).

So we **must not rely on LISTEN/NOTIFY for correctness.** The poll loop is the correctness mechanism: even if every notification was lost, the worker polls every `POLL_INTERVAL` and sees the job. LISTEN/NOTIFY just reduces typical latency from ~1s to ~5ms.

> **Rule:** LISTEN/NOTIFY is a latency optimization, not a correctness contract. The poll is the source of truth.

## Why a dedicated connection for the listener

asyncpg's connection pool checks connections out for a query and returns them afterward. A connection that's been `LISTEN`ed on can end up being used for unrelated queries by a different part of the code, which breaks the subscription (or at least makes it very confused).

The fix: **one raw asyncpg connection per listener, never returned to any pool.** That connection is used exclusively for `LISTEN` and receiving notifications. All actual DB work goes through the SQLAlchemy pool on separate connections.

[app/queue/notify.py](../app/queue/notify.py) does exactly this: `asyncpg.connect(...)` bypasses the SQLAlchemy engine entirely. The connection is closed when the worker shuts down.

## Payload size limits

Postgres `NOTIFY` payloads are limited to about 7.8 KB after encoding. Don't put the job payload in the notification. Put **just the queue name** (that's what we do) or at most the job id. The worker queries the DB anyway to claim, so the notification's job is just to say "wake up, look at the table."

## Performance notes

- Notifications are fast. Microseconds inside Postgres, single-digit milliseconds end-to-end including network.
- Postgres has a global notification buffer. Under extreme load (hundreds of NOTIFY per second across all connections), buffer management can become a bottleneck. Rare at our scale.
- `LISTEN` uses very little memory and CPU. You can have thousands of listeners.

## Comparison to real brokers

Every real broker solves "how does an idle consumer know a message is ready?" with some push mechanism:

- **Redis** — `BLPOP` (blocking pop): consumer blocks on a Redis connection until the list has an item. Millisecond latency.
- **RabbitMQ** — `basic.consume` with AMQP: the broker pushes messages over a long-lived channel.
- **Kafka** — long-poll: consumers poll with a timeout (typically seconds); broker returns as soon as any partition has data.
- **SQS** — long-poll with `WaitTimeSeconds` up to 20 s; same idea as Kafka.

Postgres's `LISTEN/NOTIFY` is the analogous mechanism for queue-on-a-DB. Works well; has the drop-on-disconnect property Kafka and RabbitMQ avoid with persistent queues. That's why **we back it with polling**, where a Kafka consumer does not need to.

## Failure modes specific to LISTEN/NOTIFY

1. **Long transactions on the producer side** — if the enqueuing transaction is slow to commit, the notification is also slow. Normally a non-issue because enqueues are tiny INSERTs.
2. **Unrelated long-running transactions** — if another session holds a very old snapshot (for MVCC reasons), `NOTIFY` delivery can be slightly delayed. This is a "only at scale" concern.
3. **Connection flakiness** — any network interruption that drops the listener connection means missed notifications during the gap. Asyncpg reconnects, but anything sent during the disconnect is lost. **Polling handles this**.

## Exercise: measure the latency win

```bash
# one terminal
python -m app.cli reaper &
python -m app.cli worker --no-listen         # pure polling
# default poll interval: 1.0s

# another terminal
python -m app.cli submit send_email --payload '{"to":"a@b.com"}' && date +%N
# (the handler prints, presumably up to ~1s later)
# note the timing difference.

# then:
python -m app.cli worker                      # with LISTEN/NOTIFY
python -m app.cli submit send_email --payload '{"to":"a@b.com"}' && date +%N
# handler prints within milliseconds.
```

## Code pointer

- [app/queue/notify.py](../app/queue/notify.py) — the `NotifyListener` class with dedicated connection.
- [app/workers/worker.py](../app/workers/worker.py) — `Worker.run` combining poll + notify.
- [app/api/submit.py](../app/api/submit.py) — `notify_new_job` call after enqueue.
- [app/cli.py](../app/cli.py) — `--no-listen` flag to disable for demo.
