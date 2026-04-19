# 09 — Idempotency

## Definition

A function is **idempotent** if running it N times has the same observable effect as running it once. Formally: `f(x); f(x); f(x)` produces the same world state as `f(x)`.

Why this matters here: the queue delivers **at-least-once** (see [13_delivery_semantics.md](13_delivery_semantics.md)). Under at-least-once, every handler will eventually be invoked more than once for the same job. Not occasionally. **Inevitably.**

Concretely:

- A worker runs the handler successfully, crashes before writing `state='succeeded'`. Reaper requeues. Another worker runs the handler.
- A worker's network partitions after the handler's side effect has been committed by the downstream but before the queue has been told. Reaper requeues.
- A scheduled retry fires but the previous attempt's side effect did land — just was not recorded.

You cannot *prevent* this (see the Two Generals' Problem in [13_delivery_semantics.md](13_delivery_semantics.md)). You can only *survive* it. The mechanism for surviving it is: **make the handler idempotent.**

## A concrete example of the failure

Start with this handler:

```python
@register("charge_card")
async def charge_card(payload, ctx):
    amount = payload["amount"]
    token = payload["token"]
    CHARGES.append({"amount": amount, "token": token, ...})   # this is our "downstream"
```

`CHARGES` is a Python list representing what would be a charges table. Every call appends. If this job runs twice, the user is charged twice. See [app/handlers/charge_card.py](../app/handlers/charge_card.py).

Simulate a double-run:

```bash
# lease short, handler slower than lease, no heartbeat
python -m app.cli submit charge_card --payload '{"amount":100,"token":"tok_abc"}'
# kill the worker partway, let the reaper reclaim, start a new worker.
```

The `CHARGES` list will end up with two entries. You've just double-charged your fictional user.

## The options for making a handler idempotent

### 1. The downstream supports idempotency keys

**Preferred whenever available.** Every mature payment API (Stripe, Braintree), every mature email API (SendGrid, Mailgun, SES), every cloud provider, has an "Idempotency-Key" or similar header. You pass a unique key (often, the job id). If the server has seen that key before, it returns the original result instead of doing the operation again.

```python
@register("charge_card")
async def charge_card(payload, ctx):
    await stripe.charges.create(
        amount=payload["amount"],
        source=payload["token"],
        idempotency_key=str(ctx.job_id),      # <<< the magic
    )
```

If this handler runs twice, Stripe sees the same `idempotency_key` on the second call and returns the original charge without charging again. The ledger has one entry. The cost to you is passing a string.

Crucially: **the idempotency key is the job id, not a random UUID per call.** A random UUID makes every retry look fresh. The job id is stable across retries — that's the point.

### 2. A local idempotency table

If the downstream doesn't support an idempotency key (older vendor, internal service, database row mutation), you can maintain one yourself:

```sql
CREATE TABLE processed_jobs (
    job_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

In the handler:

```python
@register("charge_card")
async def charge_card(payload, ctx):
    # Try to claim this job_id. If already present, bail out — we've run.
    result = await db.execute(
        "INSERT INTO processed_jobs(job_id) VALUES (:id) ON CONFLICT DO NOTHING",
        {"id": ctx.job_id}
    )
    if result.rowcount == 0:
        return  # already processed
    # ... do the side effect ...
```

The key insight: **the INSERT and the side effect are ideally in the same transaction.** If the side effect is writing a row into your own database, this is easy — both happen in one transaction. If the side effect is calling a remote service, you get **eventual** idempotency: the INSERT protects against running it twice *from this process*, but a worker that crashed between the remote call and the INSERT will still double-run.

### 3. Design operations to be naturally idempotent

Some operations are idempotent without any extra work:

| Operation | Idempotent? | Why |
|---|---|---|
| `set_user_email(id, email)` | yes | overwriting the same email twice → same state |
| `mark_order_shipped(id)` | yes | setting a boolean to true twice is the same as once |
| `delete_file(path)` | yes | once deleted, deleting again is a no-op |
| `send_email(to, subject, body)` | **no** | two emails sent |
| `append_to_log(line)` | **no** | two entries in the log |
| `charge_card(amount, token)` | **no** | two charges |
| `increment_counter(user_id)` | **no** | counter is 2 instead of 1 |

Non-idempotent patterns have two common fixes: either apply an idempotency key (case 1 above), or rewrite the operation to be idempotent. `increment_counter` → `set_counter_to_N` if you can compute N; `append_to_log(line, id)` with a `UNIQUE` constraint on `id` so the second append is a no-op.

### 4. Accept the duplicate

Sometimes the downstream fundamentally cannot support idempotency. Sending a physical letter via a postal-mail API, for example. For these, the engineering tradeoff is:

- Reduce the probability of duplicates via tight leases and graceful shutdown.
- Accept that under the extreme failure modes, duplicates happen.
- Design the rest of the system so that a duplicate is survivable (e.g., include a "you may have received this twice" postscript on physical mail).

## The right level for idempotency

A common bug is putting the idempotency check **after** the side effect. Order matters:

```python
# WRONG
async def handler(payload, ctx):
    result = await downstream_do_side_effect(payload)
    await record_that_we_did_it(ctx.job_id)
```

If the worker crashes between line 3 and line 4, we've done the side effect but not recorded it. Next run → double side effect.

```python
# CORRECT
async def handler(payload, ctx):
    if await we_already_did_this(ctx.job_id):
        return
    result = await downstream_do_side_effect(payload)
    await record_that_we_did_it(ctx.job_id)
```

Slightly better — but still not perfect. Between line 4 and line 5 we can still crash. For many cases this is acceptable (the second run will redo the side effect, but the check *usually* catches it). For strict cases, either:

- Run the check and the record in the same local transaction as the side effect (if the side effect is local), **or**
- Use downstream idempotency keys so the side effect itself is de-duped.

## Connection to HTTP methods

You've probably heard "PUT is idempotent, POST is not." That's the HTTP side of the same idea.

- `PUT /users/42` with a body sets the user record. Doing it twice → same final state.
- `POST /users` creates a new user each time.

The job-queue idempotency question is closely related but different: it's about the **handler** being idempotent, not about the API that triggered the job.

Example of both mattering for one operation:

1. Mobile app hits `POST /signup`. Network flakes. Mobile app retries. Server sees two POSTs.
2. API layer: must not create two users. Fix with unique constraint on email or an `Idempotency-Key` HTTP header.
3. API inserts the user and enqueues `send_welcome_email`.
4. Job runs. Worker crashes mid-send. Reaper requeues. Job runs again.
5. Handler must not send two emails. Fix with SendGrid's `X-MSYS-API` idempotency key (their version) or similar.

Two independent places where idempotency is needed. Fixing one does not fix the other.

## Exercise — observe the double-charge

```bash
# 1. Start a worker (default lease 60s) and the reaper.
# 2. Submit a charge job with a slow downstream:
python -m app.cli submit charge_card --payload '{"amount":100,"token":"tok_A"}'

# 3. While the handler is sleeping, `kill -9` the worker.
# 4. Wait lease + grace (~65s). Start a new worker.
# 5. In Python, inspect app.handlers.charge_card.CHARGES — two entries.
```

Now fix `charge_card` using the idempotency-table pattern from section 2 above. Re-run the same scenario. One entry.

## Further reading

- [Stripe's API Idempotency documentation](https://stripe.com/docs/api/idempotent_requests) — the reference implementation of HTTP idempotency keys; read this once to see it done right.
- [Honeycomb on exactly-once](https://www.honeycomb.io/blog/introducing-exactly-once-delivery) — good practical writeup.
- The [outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html) — how to combine a DB write and a message enqueue atomically.

## Code pointer

- [app/handlers/charge_card.py](../app/handlers/charge_card.py) — deliberately non-idempotent; used by the [docs/testing.md](testing.md) double-charge demo.
- [app/queue/errors.py](../app/queue/errors.py) — `NonRetryable` for deterministic failures that shouldn't be retried at all.
