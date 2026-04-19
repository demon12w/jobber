# 08 — Retries, exponential backoff, and jitter (deep dive)

The second of the two deepest docs in this lab. If `SKIP LOCKED` was the Postgres internals you needed to understand, this is the **math and intuition** you need for distributed-systems thinking more broadly.

## Why retry at all

Production failures fall broadly into two categories:

- **Transient.** Network blip, TCP reset, DB deadlock, downstream 503, load spike, momentary resource contention, TLS handshake timing out because a DNS lookup was briefly slow. These **will succeed if retried in a few seconds**. They constitute **the large majority** of all production failures in any system that talks to anything over a network.
- **Permanent.** Bad input, missing dependency, auth failure, bug in the handler, SKU that doesn't exist in the database, credit card that's been canceled. Retrying does **not** help; it produces the same error deterministically.

A robust system retries transient failures (cheaply fixing a lot of them) and does not retry permanent ones. The handler tells the queue which is which by either returning normally (success), raising a generic `Exception` (transient, retry), or raising `NonRetryable` (permanent, go straight to dead). See [app/queue/errors.py](../app/queue/errors.py).

## The naive attempt: retry immediately

Handler fails? Try again right now.

```python
while True:
    try:
        do_the_thing()
        break
    except:
        pass   # try again
```

Why this is bad, beyond the obvious "tight loop":

Imagine SendGrid just went down. A thousand welcome-email jobs fail at roughly the same moment. Each retries immediately. SendGrid comes back up at T=3.0 seconds. At T=3.0 seconds, **one thousand requests arrive at SendGrid in the first instant**. SendGrid is overloaded — it fails again. All thousand retry. Same instant next time. **Thundering herd.** The retries themselves are why SendGrid can't recover.

## Next attempt: fixed delay

Retry after a fixed N seconds.

```
attempts 1, 2, 3, 4, 5:
delay      5, 5, 5, 5, 5
```

Better — you're no longer looping as fast as the CPU allows. But you still get thundering herd, just at 5-second intervals. All 1,000 jobs wait 5 seconds, then all 1,000 hit SendGrid simultaneously.

## Linear backoff

Wait `attempts * base` seconds.

```
attempts 1, 2, 3, 4, 5:
delay    5, 10, 15, 20, 25
```

Worse-case waits grow without bound. Good for reducing herd in some configurations. Still suffers from correlated retries: workers that failed at the same T will all retry at T+5, T+15, T+30.

## Exponential backoff

Wait `base ** attempts` seconds.

```
base = 2
attempts 1, 2, 3, 4, 5, 6, 7, 8, 9, 10:
delay    2, 4, 8, 16, 32, 64, 128, 256, 512, 1024
```

This is the canonical form. Derivation: **if downstream recovery doubles its capacity over time** (typical for auto-scaling systems), then exponential retry consumes a roughly-constant fraction of the recovering capacity instead of overwhelming it.

Exponential backoff alone was good enough for decades. It's still the default in most frameworks.

## The cap

Without a cap, `2^20 = 1,048,576` seconds ≈ **12 days**. A job that fails 20 times would wait 12 days between attempts. Absurd.

Set a cap. In this lab, default `BACKOFF_CAP_SECONDS = 3600` (1 hour). Formally:

```
delay = min(cap, base ** attempts)
```

After the cap is reached, all further delays are exactly `cap`.

## Exponential backoff is still a herd

Here is the subtle bug with plain exponential: **all failing workers pick the same delay deterministically.** If 1,000 jobs all failed at T=0 with exponential `base=2`, then:

- All retry at T=2.
- They all hit the (recovering) downstream simultaneously.
- Most fail again — the downstream wasn't ready yet.
- All retry at T=4. Same again.
- All retry at T=8. Same again.

The spacing doubles but the herd size doesn't shrink — every retry round is synchronized.

## Jitter: randomize the wait

**Jitter** breaks correlation between retries by mixing in randomness. There are three canonical forms, all from a much-cited 2015 AWS Architecture Blog post: ["Exponential Backoff And Jitter" by Marc Brooker](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/). Read it. Seriously. It's 1,500 words of the best engineering writing on the topic.

Let `backoff = min(cap, base ** attempts)`.

### Full jitter

```
delay = random.uniform(0, backoff)
```

The delay is **anywhere between 0 and the exponential backoff value.** Uniformly random.

| attempts | backoff | delay distribution |
|---|---|---|
| 1 | 2 | uniform(0, 2) |
| 2 | 4 | uniform(0, 4) |
| 3 | 8 | uniform(0, 8) |

Retries spread uniformly across a growing window. This is what this lab defaults to — see `exponential_full_jitter` in [app/queue/retry.py](../app/queue/retry.py).

The AWS post's simulations showed full jitter **most reduces load on the downstream** — the herd is spread maximally.

### Equal jitter

```
delay = (backoff / 2) + random.uniform(0, backoff / 2)
```

Half of the delay is deterministic (`backoff/2`), half is random. Less variance in completion time than full jitter — no retry happens absurdly fast. Slightly worse at reducing peak load.

### Decorrelated jitter

```
delay = min(cap, random.uniform(base, last_delay * 3))
```

Notice: the delay depends on the **previous delay**, not on the attempt count. Each retry's range drifts based on the outcome of the last one.

Marc Brooker's simulations showed this strategy performs at least as well as full jitter in all tested regimes and strictly better in some. AWS later recommended it as the default.

In this lab: `exponential_decorrelated_jitter` in [app/queue/retry.py](../app/queue/retry.py). Handlers opt into it via `@register("name", retry_strategy="exponential_decorrelated_jitter")`.

### Quick visual

```
attempt   no-jitter      full-jitter (window)      equal-jitter (window)
  1        2              0 ─── 2                    1 ──── 2
  2        4              0 ─────── 4                2 ─────── 4
  3        8              0 ─────────────── 8        4 ─────────── 8
  4       16              0 ──────────────────── 16  8 ─────────────── 16
```

Rectangular windows = uniform distribution across that range. Jitter strategies differ in *where* the window is placed and *how large* it is.

## When NOT to retry

If the error is deterministic, retrying is pure waste. Cases:

- **Malformed payload.** `KeyError: 'user_id'` on retry 1 will be `KeyError: 'user_id'` on retry 2.
- **Auth failure.** If the token is invalid, it will be invalid at T+2, T+4, T+8.
- **Business-logic failure.** Card declined? The card is still declined in two seconds. (Some rejections are genuinely transient — insufficient funds on a debit card can change. But most are not.)
- **Not-found.** The thing doesn't exist. Retrying doesn't make it exist.

Raise `NonRetryable` from the handler in these cases:

```python
@register("send_email")
async def send_email(payload, ctx):
    if "to" not in payload:
        raise NonRetryable("payload missing required 'to' field")
    ...
```

Sends the job straight to `dead`. A human decides whether to fix the payload and revive, or drop the job.

## The retry schedule, in this lab's code

Path in [app/workers/worker.py](../app/workers/worker.py):

```python
except Exception:
    if attempts >= max_attempts:
        mark_dead(...)
    else:
        delay = compute_delay(strategy, attempts)
        mark_retry(..., delay_seconds=delay)
```

`mark_retry` sets `run_at = now() + delay`, `state = 'pending'`. The next poll picks the job up — or, if `LISTEN/NOTIFY` isn't enough to skip the delay, the poll interval does.

Crucially, the retry decision is made by the **worker that just failed** — not by the reaper, not by a cron. This keeps the logic local and testable.

## Circuit breakers (beyond the scope of this lab, but you should know)

Per-job backoff handles a single job's retry schedule. It does **not** stop the pool-wide problem: "we have 10,000 pending jobs and every one of them will hit SendGrid when the backoff times out."

A **circuit breaker** watches the failure rate on a downstream. If 95% of the last 100 calls failed, "open" the circuit — immediately fail any new call without even trying. After a cool-down, let one call through ("half-open"); if that succeeds, close the circuit.

Netflix's [Hystrix](https://github.com/Netflix/Hystrix) popularized this pattern, though Hystrix itself is no longer maintained (its successor is [resilience4j](https://resilience4j.readme.io/)). Most production queue workflows bolt a circuit breaker around the handler's calls to downstream services.

Out of scope for this lab. Mentioned so you know it exists; you will want it at scale.

## Relation to HTTP

If the handler itself makes an HTTP call, you now have **two layers of retry**:

- The HTTP client library (httpx, requests, urllib3) has its own retry logic — usually configurable, often default-disabled.
- The job queue has its own retry logic.

Think carefully about the multiplication. If the HTTP client retries 3 times per call and the queue retries 5 times, a single deterministic failure can hit the downstream **15 times** before landing in `dead`. In most cases you want retries at exactly one layer, not both.

Advice: **disable HTTP-client retries in handler code**. Let the job queue do retries. Rationale: the queue retry has persistence (a worker crash between HTTP retries is fine), jitter, and backoff policy you control. The HTTP client retries don't, and they share a process lifetime with the worker.

## Comparison with other systems

| System | Default backoff | Jitter |
|---|---|---|
| This lab | exponential_full_jitter, base=2, cap=3600 | yes |
| Celery | exponential (`retry_backoff=True`) | `retry_jitter=True` (default since 4.0) |
| Sidekiq | `(count ** 4 + 15 + (rand * 30 * (count + 1)))` — literal formula from sidekiq source | yes |
| AWS SDK | decorrelated jitter (post-2019) | yes |
| Kubernetes | exponential, cap = 5 min, with jitter | yes |
| HTTP `Retry-After` header | server-dictated | no (trusts server) |

## Exercise

Submit 50 jobs that always raise, watch the retry schedule in real time:

```bash
python -m app.cli crash-test --mode raise --count 50 --max-attempts 6
```

In psql:

```sql
SELECT attempts, state, run_at - now() AS retry_in, last_error
FROM jobs
WHERE handler_name = 'crashy' AND state IN ('pending', 'running')
ORDER BY created_at DESC
LIMIT 20;
```

Watch `retry_in` values. With `exponential_full_jitter` and base=2, you should see values uniformly distributed:
- attempt 1: retry_in between 0 and 2 seconds
- attempt 2: retry_in between 0 and 4 seconds
- attempt 3: retry_in between 0 and 8 seconds
- and so on

Compare by changing the default strategy in [app/queue/retry.py](../app/queue/retry.py) to `exponential` (no jitter) and re-running: every retry fires at the exact backoff value; you'll see 50 rows with identical `retry_in`.

## Further reading

- Marc Brooker, ["Exponential Backoff And Jitter"](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/) — the canonical AWS Architecture Blog post.
- [The Tail at Scale](https://research.google/pubs/the-tail-at-scale/), Dean & Barroso — broader context on how tail latencies and retries interact.
- Sidekiq's retry source code — see `lib/sidekiq/job_retry.rb`; their formula is a practical example.

## Code pointer

- [app/queue/retry.py](../app/queue/retry.py) — all five strategy functions.
- [app/workers/worker.py](../app/workers/worker.py) — the `_finish_retry_or_dead` branch.
- [app/queue/errors.py](../app/queue/errors.py) — `NonRetryable` sentinel.
