# 05 — `SELECT ... FOR UPDATE SKIP LOCKED` (deep dive)

This is one of the two most important docs in this lab. If you take one Postgres internal away from the whole exercise, take this one.

## TL;DR

`FOR UPDATE SKIP LOCKED` tells Postgres: "If you hit a row that some other transaction has already locked, **don't wait for it, don't error out — just skip it and move on to the next row.**" With this behavior, many workers can claim different rows in parallel with zero contention.

Before 2016, Postgres did not have this feature. That's why the old advice "don't use a database as a queue" was actually correct *for that version of Postgres*. With 9.5, the advice no longer applies.

## A bit of history

Postgres 9.5 was released on **January 7, 2016**. Two things in that release mattered for queue workloads:

- `INSERT ... ON CONFLICT DO UPDATE` (upserts).
- `SELECT ... FOR UPDATE SKIP LOCKED`.

The SKIP LOCKED patch ([commit `df630b0d`](https://git.postgresql.org/gitweb/?p=postgresql.git;a=commit;h=df630b0dd5ea2de52972d456f5978a012436115e)) was specifically motivated by queue workloads. The Postgres team had been watching people build queues on the database, hit the lock-contention wall, and either give up or spend weeks implementing advisory-lock gymnastics. SKIP LOCKED is the "we hear you — here's the primitive you need" response.

Before 9.5, if you wanted N parallel workers on one table, you had three bad options:

1. **Serialize** via a table-level lock. Throughput = single worker.
2. **Advisory locks** per hash-of-id. Complex, easy to get wrong.
3. **Shard** jobs across N tables, one per worker. Fragile and loses ordering.

9.5 collapsed all three into a single line of SQL.

## What `FOR UPDATE` does, mechanically

A plain `SELECT` returns rows according to a *snapshot* — Postgres's Multi-Version Concurrency Control (MVCC) gives each transaction a consistent view of the database as of the moment its snapshot was taken. Readers don't block writers; writers don't block readers; everyone sees what they were going to see.

`SELECT ... FOR UPDATE` is different. It says "I intend to update these rows, so take a **row-level exclusive lock** on each one." Specifically:

- For each returned row, the transaction acquires a lock on that tuple. The lock is implemented using the row's `xmax` field (which normally tracks the transaction that deleted/updated the row) in combination with Postgres's **multixact** machinery when multiple transactions want interest in the same row.
- Other transactions that try to `UPDATE`, `DELETE`, or `SELECT ... FOR UPDATE` the same row will **block** until the locking transaction commits or rolls back.
- Other transactions doing plain `SELECT` still work, still see the snapshot they saw before.

So `FOR UPDATE` by itself is correct for concurrent workers — two workers can't claim the same row. But correctness is not the whole story: the loser of the race **waits** for the winner's transaction to finish. If two workers hit the same candidate row, the loser spends time blocked for no good reason — there are other rows it could have claimed.

## What `SKIP LOCKED` changes

`SKIP LOCKED` modifies the lock acquisition:

- Planner/executor is scanning rows matching the `WHERE` clause.
- Before returning a candidate row, it attempts to acquire the row lock.
- If another transaction already holds a conflicting lock on that row, the default behavior is **block** (wait for the lock). `NOWAIT` says "raise an error immediately instead of waiting." `SKIP LOCKED` says "silently skip this row and try the next one from the scan."

So the three variants of `FOR UPDATE`:

```
FOR UPDATE                -> block until lock released
FOR UPDATE NOWAIT         -> error immediately
FOR UPDATE SKIP LOCKED    -> try the next row
```

For a queue workload, `SKIP LOCKED` is exactly right. If the row at the top of the queue is being claimed by someone else, you don't want to wait — you want the second-best row.

## Parallel claims, visualized

Worker A and Worker B both run:

```sql
UPDATE jobs SET state='running', ...
WHERE id = (
  SELECT id FROM jobs WHERE state='pending'
  ORDER BY run_at FOR UPDATE SKIP LOCKED LIMIT 1
)
RETURNING id;
```

At approximately the same moment. Five candidate rows in the queue:

```
                            workers
                             A   B
                             |   |
        ┌───┬─────v───v──────┐
  row 1 │ J │ LOCK-A         │   A's subquery locks row 1.
        ├───┼────────────────┤
  row 2 │   │   LOCK-B       │   B's subquery sees row 1 is locked (SKIP), moves to row 2, locks row 2.
        ├───┼────────────────┤
  row 3 │   │                │   Next worker would get this.
        ├───┼────────────────┤
  row 4 │   │                │
        ├───┼────────────────┤
  row 5 │   │                │
        └───┴────────────────┘

A's outer UPDATE then sets row 1 to running, commits, releases the lock.
B's outer UPDATE sets row 2 to running, commits, releases the lock.
Neither blocked. Neither saw the other's row.
```

With N workers and N available jobs, you get N concurrent claims with no waiting.

## The index matters

`SKIP LOCKED` skips *locked rows*, but the scan underneath still has to find candidates. If your query does a **sequential scan** of the whole `jobs` table to find pending rows, then:

- With 100k rows in the table and 10 currently-running jobs at the front, each worker scans 100k rows before getting to one that isn't locked.
- Throughput collapses.

The fix is an **index** that filters the scan down to the candidates and orders them the right way. In this lab:

```sql
CREATE INDEX ix_jobs_claim
ON jobs (queue_name, priority, run_at)
WHERE state = 'pending';
```

Three things happen:

- The `WHERE state='pending'` is a **partial index** — only pending rows are in the index. The rest of the table (succeeded, dead) never gets visited.
- The `(queue_name, priority, run_at)` column order matches the `WHERE queue_name=... ORDER BY priority DESC, run_at ASC` in the claim query, so the planner can walk the index in sorted order.
- `SKIP LOCKED` then applies: walk the index, try to lock each candidate, skip the locked ones.

Without this index, `SKIP LOCKED` is still correct but throughput is abysmal past a few thousand rows.

Verify the index is being used:

```
EXPLAIN (ANALYZE, BUFFERS)
SELECT id FROM jobs WHERE state='pending' AND run_at <= now() AND queue_name='default'
ORDER BY priority DESC, run_at ASC
FOR UPDATE SKIP LOCKED LIMIT 1;
```

You should see `Index Scan using ix_jobs_claim`. If you see `Seq Scan`, something is wrong.

## Failure modes specific to `SKIP LOCKED`

### Long-running transactions

Postgres's MVCC keeps old row versions around until no running transaction could still need them (the "xmin horizon"). If some unrelated query holds a long transaction open, autovacuum can't reclaim old row versions in the `jobs` table, and the table **bloats** — the index scan has to skim past dead tuples.

**Mitigation:** keep the producer's and worker's transactions short. Don't wrap the *handler* in a DB transaction. Claim in one transaction, run the handler with no DB transaction open, then open a new transaction to record the result.

### Autovacuum tuning

A queue table has extreme churn: every job row gets inserted, updated several times, and eventually deleted or archived. Autovacuum's default settings (`autovacuum_vacuum_scale_factor = 0.2`) trigger a vacuum when 20% of the table is dead tuples — too loose for queue traffic. For the `jobs` table specifically, lower it:

```sql
ALTER TABLE jobs SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_cost_limit = 2000
);
```

This is one of the "knowing when to tune" moments that comes up in production.

### `NOTIFY` delivery inside long transactions

Postgres buffers `NOTIFY` messages and delivers them on **commit** of the notifying transaction. If the enqueue is inside a transaction that takes 60 seconds to commit for unrelated reasons, the notification is buffered for 60 seconds and arrives late. Normally this isn't an issue in a queue workload because enqueue transactions are tiny — but it's worth being aware of. See [12_listen_notify.md](12_listen_notify.md).

## Benchmark expectations

Rough, order-of-magnitude, on a reasonable developer laptop with Postgres 16 and the claim index in place:

| Workers | Jobs/sec (empty payload, no-op handler) |
|---|---|
| 1 | ~1,500 |
| 4 | ~5,000 |
| 16 | ~8,000–12,000 |
| 32 | ~10,000–15,000 |

Past ~20 workers the bottleneck becomes the DB's own throughput (WAL fsync, row locking machinery) rather than the worker loop. On production-grade hardware with fast disks, 30k/sec is achievable.

These are not rigorous benchmarks — they're anchors so you know what order of magnitude to expect. Don't use them as a marketing number.

## Other databases

| DB | Equivalent |
|---|---|
| PostgreSQL | `SELECT ... FOR UPDATE SKIP LOCKED` (9.5+) |
| MySQL | `SELECT ... FOR UPDATE SKIP LOCKED` (8.0+, 2018) |
| SQL Server | `WITH (READPAST)` (older; similar semantics) |
| Oracle | `SELECT ... FOR UPDATE SKIP LOCKED` (11g+) |
| SQLite | No equivalent — SQLite is single-writer; the whole DB is effectively one lock, which is its own form of serialization |
| MariaDB | `SELECT ... FOR UPDATE SKIP LOCKED` (10.6+) |

All of them have roughly the same semantics. If you write your queue carefully, it can be reasonably portable.

## Live exercise

With two workers running, open `psql` and run:

```sql
SELECT pid, state, wait_event_type, wait_event, query
FROM pg_stat_activity
WHERE state <> 'idle';
```

You can watch:
- The claim query running (very briefly).
- Idle connections (workers waiting for NOTIFY or poll interval).

If you see `wait_event = 'Lock' AND wait_event_type = 'tuple'`, someone is waiting on a row lock — which should be exceedingly rare with `SKIP LOCKED`. If you see it a lot, you may have misconfigured the query or have contention from somewhere else.

## Further reading (real Postgres internals)

- PostgreSQL 9.5 release notes: https://www.postgresql.org/docs/release/9.5.0/
- The commit that introduced `SKIP LOCKED`: https://git.postgresql.org/gitweb/?p=postgresql.git;a=commit;h=df630b0dd5ea2de52972d456f5978a012436115e
- Postgres docs: https://www.postgresql.org/docs/current/sql-select.html — search for "SKIP LOCKED".
- "What's new in Postgres 9.5" (January 2016 blog posts by 2ndQuadrant and Citus).

## Code pointer

- [app/queue/claim.py](../app/queue/claim.py) — the `_CLAIM_SQL` constant.
- [app/models/job.py](../app/models/job.py) — the `ix_jobs_claim` partial index.
- [alembic/versions/0001_create_jobs_table.py](../alembic/versions/0001_create_jobs_table.py) — migration that creates both.
