# 03 — The job state machine

Every job in our `jobs` table has a `state` column. It is an enum with exactly five values:

```
pending | running | succeeded | failed | dead
```

Why five, and why these specifically? That's what this doc answers.

## Why states at all

The simplest "queue" is a list: a table with no state column, where "the queue" is "the rows that haven't been deleted yet." Claim a row → delete it → run it. Why not do that?

Three reasons:

1. **Visibility.** An operator (a human, a dashboard, an alert) needs to answer "how many things are being worked on right now?", "how many have we given up on?", "how many are waiting?" Without a state column there is no way to distinguish "currently running" from "not yet picked up."
2. **Durability on failure.** If you delete the row at the moment of claim, and then the worker crashes, the job is **lost**. You want the row to survive the crash. States let you say "claimed but not done" as a distinct status that survives a worker death.
3. **Retries.** A "failed" job that will be retried is in a different operational position from a "failed" job we have given up on. Collapsing them gives you no way to tell the difference.

## The five states

```
       enqueue (row inserted)
            |
            v
       [pending] -------- claim --------> [running] ---- handler ok -------> [succeeded]
            ^                                |    \
            |                                |     \-- handler raises --+
            |                                |                          |
            |                                |                          v
            |                                |                     [failed]   (transient)
            |                                |                          |
            |                                |                          | attempts < max:
            |                                |                          | schedule retry
            |                                |                          v
            +---- (state=pending, run_at in the future) <---------------+
            |                                |                          
            |                                |                          attempts >= max:
            |                                |                          v
            |                                |                      [dead]    (terminal)
            |                                |
            |                                | lease expired (worker silent)
            |                                v
            |                            (reaper) --> pending
            |                                (lease_version bumps;
            |                                 original worker's finish updates are rejected)
            +--------------------------------+
```

The five states, in words:

| state | meaning | terminal? |
|---|---|---|
| `pending` | Waiting to be picked up. `run_at <= now()` makes it claimable. | no |
| `running` | A worker has claimed this and is (maybe) executing the handler. | no |
| `succeeded` | The handler returned normally. | **yes** |
| `failed` | The handler raised on the most recent attempt. Retry is scheduled if attempts remain. **This is a transient state.** | no |
| `dead` | Retries are exhausted (or a `NonRetryable` was raised). Human review needed. | **yes** |

Only `succeeded` and `dead` are terminal. Everything else can transition further.

### Why `failed` is transient, not terminal

If `failed` and `dead` were the same state, a dashboard query like "are we having trouble?" would not distinguish "we failed and are about to try again (possibly normal)" from "we failed and have given up (always bad)." The two deserve different alerting thresholds, and often different humans looking.

In the code we set `state='failed'` only **between** attempts — actually, we go straight from `running` to `pending` with `run_at` in the future for a retryable failure, which is even cleaner. The `failed` state is really useful only as a short-lived intermediate, and some implementations (ours included, in the `mark_retry` path) skip it. See [app/queue/claim.py](../app/queue/claim.py) — the retry path goes `running → pending`.

## Every transition, who triggers it

| from | to | who | when |
|---|---|---|---|
| (nothing) | `pending` | producer | `enqueue()` inserts a row |
| `pending` | `running` | worker | successful atomic claim |
| `running` | `succeeded` | worker | handler returned normally |
| `running` | `pending` (with retry delay) | worker | handler raised + attempts remain |
| `running` | `dead` | worker | handler raised + attempts exhausted, OR raised `NonRetryable` |
| `running` | `pending` | **reaper** | lease expired (worker was silent) |
| `dead` | `pending` | human via API | `POST /jobs/{id}/revive` |

The reaper is the only transition that does not originate from a worker. This is deliberate — see [07_worker_crashes.md](07_worker_crashes.md).

## Example SQL snapshots

A healthy production system:

```
SELECT state, count(*) FROM jobs GROUP BY state;
 state     | count
-----------+--------
 succeeded | 482710
 running   |     17
 pending   |    344
 dead      |      9
```

`dead` grows slowly over weeks. `running` stays roughly constant (at most, your worker concurrency). `pending` is small most of the time; spikes during bursts and drains.

A sick system:

```
 state     | count
-----------+--------
 succeeded | 482710
 running   |   2041     <- alarming: way more than worker concurrency
 pending   |  82344     <- queue is not draining
 dead      |   1412     <- something is broken and giving up a lot
```

`running` > worker concurrency means zombies are sitting in `running` with expired leases; reaper isn't catching up. `pending` climbing means workers are falling behind production.

## A subtle bug to foreshadow

Suppose a worker enters `running`, starts executing the handler, the handler succeeds, the worker is about to write `SET state='succeeded'` — and the worker process dies. The row is still `running`. No one will ever mark it done. It sits there forever.

That's the problem leases (Phase 3) solve. Without leases, `running` is a trap. With leases, `running` is "claimed, but only until the lease expires — then it's anyone's again."

## Code pointer

- [app/models/job.py](../app/models/job.py) — the `JobState` enum.
- [app/queue/claim.py](../app/queue/claim.py) — all of the state transitions, implemented as small parameterized SQL statements.
- [app/workers/reaper.py](../app/workers/reaper.py) — the `running → pending` transition on expired leases.

## Exercise

```bash
# submit some jobs
python -m app.cli submit send_email --count 5 --payload '{"to":"a@b.com"}'

# inspect
python -m app.cli stats
```

Run `SELECT state, count(*) FROM jobs GROUP BY state` in `psql` at different moments. Watch the state counts shift.
