# Testing scenarios

Ten stories that exercise one concept each. Each tells you what to do, what to expect, and what's happening in the system.

## Prerequisites

```bash
docker compose up -d                             # Postgres
pip install -r requirements.txt
cp .env.example .env
alembic upgrade head                             # create jobs table
```

Three terminals (or `tmux`):

- **T1**: `python -m app.cli worker`
- **T2**: `python -m app.cli reaper`
- **T3**: the commands in each scenario

Add more `worker` terminals as needed.

---

## 1. Baseline happy path

Prove the pipeline works end-to-end.

```bash
# T3:
python -m app.cli submit send_email --count 10 \
  --payload '{"to":"a@b.com","subject":"hi"}'
python -m app.cli stats
```

**Expected:** worker prints 10 `[send_email]` lines within ~2 seconds. `stats` shows 10 `succeeded`, 0 everything else.

**What's happening:** producer inserts 10 rows, `NOTIFY jobs_new` fires, worker wakes up, claims rows one-by-one via `SELECT FOR UPDATE SKIP LOCKED`, runs handler, marks `succeeded`.

---

## 2. Concurrency

Prove multiple workers don't collide.

```bash
# Start 4 worker terminals. Then:
python -m app.cli submit send_email --count 1000 \
  --payload '{"to":"a@b.com"}'

# wait a bit
python -m app.cli stats
```

**Expected:** `succeeded = 1000` (no more, no less). With 4 workers at ~5 jobs/sec each (due to the 200ms sleep in send_email), drains in ~50 seconds.

**What's happening:** SKIP LOCKED is the whole story. Each worker's atomic claim grabs a different row; no row is double-processed. Verify by checking no `[send_email]` line prints twice for the same job id.

---

## 3. The SKIP LOCKED-less race

Prove what would happen without SKIP LOCKED. (Educational only.)

Modify `app/queue/claim.py`: replace `FOR UPDATE SKIP LOCKED` with plain `FOR UPDATE` and wrap the claim in a condition that ignores state (e.g., drop the `state='pending'` WHERE clause for demo purposes). Alternatively — the pedagogically honest version — **remove** `FOR UPDATE SKIP LOCKED` entirely and do a SELECT-then-UPDATE in two statements as described in [04_naive_polling_fails.md](04_naive_polling_fails.md).

Start 4 workers on 100 jobs. **Observe double `[send_email]` lines** for some jobs. Revert the change. Re-run. Double lines gone.

---

## 4. Crash recovery with the reaper

Prove leases + reaper recover crashed workers.

```bash
# T1 already running worker. T2 reaper running. 

# T3:
python -m app.cli submit slow --count 5 --payload '{"duration":40,"step":3}'

# wait ~5 seconds for the worker to claim
# kill -9 the worker (get its PID via ps or Activity Monitor)

# watch T2 (reaper) for ~70 seconds
# expect: "reaper requeued 5 expired-lease jobs"

# then start a new worker:
python -m app.cli worker
```

**Expected:** 5 slow jobs complete eventually. Each job's `attempts = 2` (once for the crashed worker, once for the new one).

**What's happening:** the crashed worker left rows in `state='running'` with `leased_until=now()+60`. After 60 seconds, the lease is expired. After another 5 seconds (grace), the reaper reclaims them. The new worker picks them up.

---

## 5. Exponential backoff visualization

Watch the retry schedule.

```bash
python -m app.cli crash-test --mode raise --count 1 --max-attempts 6
```

In `psql`:

```sql
SELECT attempts, state,
       extract(epoch from (run_at - now())) AS retry_in_seconds,
       last_error
FROM jobs
WHERE handler_name = 'crashy'
ORDER BY created_at DESC
LIMIT 5;
```

Run this query every few seconds. Watch `retry_in_seconds` and `attempts` progress:

```
attempts=1  retry_in=1.34   (uniform(0, 2))
attempts=2  retry_in=3.04   (uniform(0, 4))
attempts=3  retry_in=6.51   (uniform(0, 8))
attempts=4  retry_in=11.8   (uniform(0, 16))
attempts=5  retry_in=28.9   (uniform(0, 32))
state=dead  (after max_attempts hit)
```

Compare by editing [app/queue/retry.py](../app/queue/retry.py) to use plain `exponential` (no jitter). Re-run. Every retry fires at exactly 2, 4, 8, 16, 32 — no spread.

---

## 6. Dead letter queue flow

Produce, inspect, revive.

```bash
# 1. produce
python -m app.cli crash-test --mode raise --count 1 --max-attempts 2

# 2. wait a few seconds for it to reach dead
python -m app.cli stats
# -> { "dead": 1, ... }

# 3. inspect
curl http://localhost:8000/jobs/dead/list | jq
# copy the id

# 4. revive
curl -X POST http://localhost:8000/jobs/<id>/revive

# 5. watch it fail again
python -m app.cli stats
```

**Expected:** after revive, `attempts=0, state='pending'`. Worker picks it up, the `raise` mode still raises, it goes through retries, lands in `dead` again.

---

## 7. Scheduled jobs

Prove `run_at` in the future delays execution.

```bash
python -m app.cli submit send_email --delay 30 \
  --payload '{"to":"delay@b.com"}'
python -m app.cli stats
# -> { "pending": 1 }
```

Wait 30 seconds:

```bash
python -m app.cli stats
# -> { "succeeded": 1 }
```

**What's happening:** claim query has `WHERE run_at <= now()`. Before 30s, the row is skipped by the WHERE. At 30s, it becomes claimable; the next poll (or LISTEN/NOTIFY on a re-emit) picks it up.

**Subtle:** LISTEN/NOTIFY fires on enqueue, not on run_at becoming reached, so the worker that was woken by NOTIFY will find no claimable job at that moment. It goes back to waiting. The poll interval (1s default) is what eventually picks up the now-due job. If you set a very long poll interval, scheduled jobs would be delivered up to that interval late.

---

## 8. LISTEN/NOTIFY latency improvement

Compare polling latency with and without push.

```bash
# T1: worker with NOTIFY ON (default)
python -m app.cli worker

# T3: time the latency
time (python -m app.cli submit send_email --payload '{"to":"a@b.com"}' ; sleep 0.2)
# watch T1 stdout — handler runs within milliseconds.
```

Now restart T1 with polling only and long poll interval:

```bash
# T1:
POLL_INTERVAL_SECONDS=5.0 python -m app.cli worker --no-listen

# T3: submit again
python -m app.cli submit send_email --payload '{"to":"a@b.com"}'
# watch T1: up to 5 seconds pass before the handler runs.
```

**What's happening:** without LISTEN/NOTIFY, the worker is in `asyncio.sleep(POLL_INTERVAL)` when the enqueue happens. It has to wait out the sleep before polling again. With LISTEN/NOTIFY, the NOTIFY interrupts the sleep immediately.

---

## 9. Priority

Higher-priority jobs jump the line.

```bash
# enqueue 100 low-priority
python -m app.cli submit send_email --count 100 --priority 0 \
  --payload '{"to":"low@b.com"}'

# one high-priority
python -m app.cli submit send_email --priority 5 \
  --payload '{"to":"URGENT@b.com"}'
```

**Expected:** watch the worker's stdout. The URGENT email prints **among the first 1-2 lines**, not last. Not strictly "first" because a handful of low-priority jobs may already be in-flight when the URGENT one lands.

**What's happening:** claim query orders by `priority DESC, run_at ASC`. URGENT has priority 5, others have 0; URGENT wins the ORDER BY on the next claim that happens after it's visible.

**Priority is not preemption.** A running low-priority job doesn't get kicked off. If the low-priority job were a 30-minute report, URGENT would wait up to 30 minutes behind it. In production: have enough workers that some are always free.

---

## 10. Non-idempotent handler double-execution

The most important demo. See the bug; fix it.

```bash
# T1, T2 running. Lease is 60s.
# T3:
python -m app.cli submit charge_card --payload '{"amount":100,"token":"tok_ABC"}'

# wait for worker to claim; look at worker stdout to confirm.

# Now induce a lease-expiry race:
# - kill -9 the worker (T1) WITHIN ~30 seconds of it starting
# - wait: lease + grace = 65 seconds
# - reaper requeues
# - start a new worker: python -m app.cli worker
# - watch the new worker also print "[charge_card] ... amount=100"
```

Inspect the ledger (it's an in-memory Python list in this lab):

```bash
python -c "from app.handlers import charge_card; print(charge_card.CHARGES)"
```

**Expected:** two entries for the same token. The user has been double-charged. This is what at-least-once delivery + a non-idempotent handler produces.

**Fix:** rewrite `charge_card.py` to use the idempotency-table pattern from [09_idempotency.md](09_idempotency.md):

```python
async def charge_card(payload, ctx):
    # check-then-act with an insert guard
    if ctx.job_id in _PROCESSED:
        return
    _PROCESSED.add(ctx.job_id)
    CHARGES.append(...)
```

Better: pass `ctx.job_id` as Stripe's `Idempotency-Key` header (in a real payment flow). Replay the scenario. Ledger has **one** entry.

---

## Tips

- `psql -h localhost -U narrate -d narrate_queue` to inspect the DB live.
- `SELECT state, count(*) FROM jobs GROUP BY state` is your friend.
- `SELECT * FROM jobs ORDER BY created_at DESC LIMIT 5` to see recent activity.
- `TRUNCATE jobs` between scenarios to start fresh.
