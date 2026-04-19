# 04 — Why naive polling breaks with two workers

You'd think the following worker loop works:

```python
# THIS IS THE WRONG VERSION.
job = SELECT * FROM jobs WHERE state='pending' ORDER BY run_at LIMIT 1
if job:
    UPDATE jobs SET state='running' WHERE id=:id
    run_handler(job)
```

It works fine with one worker. With two workers it has a race that will cause jobs to run twice.

## The exact race

```
T     Worker A                                Worker B
---   ----------------------------------      ----------------------------------
0     SELECT ... LIMIT 1  -> row with id=J
1                                             SELECT ... LIMIT 1  -> row with id=J   (!!)
2     UPDATE SET state='running' WHERE id=J
3                                             UPDATE SET state='running' WHERE id=J
4     run_handler(J)                          run_handler(J)
```

At step 1, Worker B sees *the same row* because Worker A's UPDATE hasn't happened yet. Both workers then write `state='running'` (the second UPDATE is a no-op from a state perspective — the state is already `running`), and both run the handler. The welcome email is sent twice.

## Why `WHERE state='pending'` doesn't save you

An obvious-looking fix:

```sql
UPDATE jobs SET state='running' WHERE id=:id AND state='pending'
```

"If someone else got here first, the state won't be `pending` anymore, so my UPDATE will be a no-op." True — **if** the two UPDATEs are serialized.

Under Postgres's default isolation level `READ COMMITTED`, they are not. Both workers' SELECTs in step 0/1 saw `state='pending'` at the same snapshot. Both UPDATEs are legal. Both return "1 row affected." Both workers run the handler.

You could bump the isolation level to `SERIALIZABLE`, which would promote one of the two transactions to a serialization failure — but:
- Now every enqueuer / consumer must retry on serialization failure.
- Throughput drops significantly; `SERIALIZABLE` is expensive.
- You still need to solve the "which row do I skip over so I can pick the next one?" problem, which is the whole point.

A better approach exists.

## Three candidate fixes

### 1. Table-level lock (`LOCK TABLE jobs IN EXCLUSIVE MODE`)

Take a global lock on the table at the start of each claim.

- **Correct.** Only one worker can be claiming at any time.
- **Slow.** Workers serialize on every claim. With N workers, only one is ever useful at a time. Throughput doesn't scale with concurrency.
- Used by: nobody who has ever benchmarked anything.

### 2. Advisory locks (`pg_try_advisory_xact_lock(job_id_as_int)`)

Postgres has a concept of advisory locks — locks on arbitrary integers. Take a per-job-id advisory lock when you claim it; release it at commit.

- **Correct.** Two workers trying to lock the same id; one succeeds, one moves on.
- **Wonky.** Job ids are UUIDs, not integers. You have to hash the UUID into a 64-bit int, accepting collision risk. The "try next row" loop has to scan candidates until it finds one whose advisory lock it can get.
- **Forgotten-lock bugs.** If the code path releases the lock somewhere it didn't expect to, you have a silent correctness bug.

### 3. `SELECT ... FOR UPDATE SKIP LOCKED`

Postgres 9.5+ (2016) added exactly the mechanism this problem needs. You say:

> "Give me the next row from this query that isn't already locked by some other transaction. Lock it for me."

This gives you atomic per-row claims, with no blocking and no contention between workers picking *different* rows.

That's the fix we use. The single-statement form:

```sql
UPDATE jobs
SET state = 'running',
    attempts = attempts + 1,
    leased_until = now() + (:lease_seconds || ' seconds')::interval,
    leased_by = :worker_id,
    lease_version = lease_version + 1
WHERE id = (
    SELECT id FROM jobs
    WHERE state = 'pending'
      AND run_at <= now()
      AND queue_name = ANY(:queues)
    ORDER BY priority DESC, run_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING *;
```

One round-trip to the DB. The `SELECT ... FOR UPDATE SKIP LOCKED` locks the chosen row (or returns nothing). The outer `UPDATE` mutates it to `running`. The lock is released at commit.

Ten workers running this statement in parallel each pick a *different* row. No blocking, no contention, no serialization. [app/queue/claim.py](../app/queue/claim.py) is this statement.

## Why the compound form instead of two statements

An alternative you'll see:

```python
# Two-statement form — also correct, but inferior.
async with session.begin():
    row = SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1
    if row:
        UPDATE jobs SET state='running' WHERE id=row.id
```

Both statements in one transaction. Works. But:

- You hold the row lock across **two round-trips** to the DB, not one.
- If the worker is slow or the network is slow between statements, the lock is held longer and throughput drops.

The compound `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED ...)` does it in a single round-trip. Strictly better.

## Why `ORDER BY priority DESC, run_at ASC`

Three reasons:

1. **Deterministic.** Without an order-by, Postgres returns rows in an arbitrary plan-dependent order. Two workers starting at the same moment could end up with radically different claim profiles.
2. **Priority semantics.** Higher-priority jobs should be claimed first.
3. **Index usability.** The claim index in [app/models/job.py](../app/models/job.py) is on `(queue_name, priority, run_at) WHERE state='pending'`. The `ORDER BY` matches the index order, so the planner can do an index scan + LIMIT 1 rather than a sort.

## Demo the bug, then the fix

See [testing.md](testing.md) scenario 3: temporarily disable `SKIP LOCKED`, start 4 workers on 100 `send_email` jobs, observe doubled `[send_email]` prints; turn it back on, re-run, problem gone.

## Code pointer

- [app/queue/claim.py](../app/queue/claim.py) — the `_CLAIM_SQL` constant is the compound-form claim.
- [app/models/job.py](../app/models/job.py) — `ix_jobs_claim`, the partial index that makes this fast.
