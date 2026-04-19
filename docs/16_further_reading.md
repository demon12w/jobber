# 16 — Further reading

Systems worth reading once you have the mental model from this lab.

## Production queues-on-a-DB to study

- **[pg-boss](https://github.com/timgit/pg-boss)** (Node.js). Very close in design to what we built. Smaller codebase than the others; easy to read. Their [data access layer](https://github.com/timgit/pg-boss/blob/master/src/plans.js) is the SKIP LOCKED dance, expanded with every edge case.
- **[River](https://riverqueue.com/)** (Go). Modern, cleanly written. Their [docs](https://riverqueue.com/docs) are excellent and cover priority, unique jobs, and batching.
- **[Oban](https://github.com/oban-bg/oban)** (Elixir). Their [documentation](https://hexdocs.pm/oban/) is particularly good at explaining design tradeoffs. Elixir-specific constructs aside, the broker design is the same.
- **[SolidQueue](https://github.com/rails/solid_queue)** (Ruby, the default job queue in Rails 8, shipped 2024). Rails team wrote [a design post](https://world.hey.com/dhh/solid-queue-v1-0-released-b6bbad1d) arguing for moving from Redis to Postgres — good modern context on the decision.
- **[GoodJob](https://github.com/bensheldon/good_job)** (Ruby). The predecessor of SolidQueue. Excellent README.

## Production broker-backed queues

- **Celery** (Python). [Documentation](https://docs.celeryq.dev/). Mature, broad; as you now know, its scope includes things beyond a plain queue (workflows).
- **Sidekiq** (Ruby on Redis). [Source code](https://github.com/sidekiq/sidekiq). The [wiki](https://github.com/sidekiq/sidekiq/wiki) has a lot of production wisdom.
- **Temporal** (Go + many clients). [Concepts docs](https://docs.temporal.io/concepts). Different category — workflow + durable execution — but heavily uses the same primitives (leases, retries, idempotency).
- **AWS SQS**. [Developer Guide](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/welcome.html). Read the "visibility timeout" section; read the "message deduplication" section.
- **Apache Kafka**. [Documentation](https://kafka.apache.org/documentation/). Different animal (log-structured, partitioned). Jay Kreps's old blog post [The Log](https://engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying) is mandatory reading if you're curious why Kafka's model matters.

## The math

- **[Exponential Backoff And Jitter](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)** by Marc Brooker (AWS). This is the foundational post. 1,500 words. Read it.
- **[The Tail at Scale](https://research.google/pubs/the-tail-at-scale/)** by Jeff Dean and Luiz Barroso. On how latency distributions compound in distributed systems; affects retry design.
- **[You Cannot Have Exactly-Once Delivery](https://bravenewgeek.com/you-cannot-have-exactly-once-delivery/)** by Tyler Treat. Short, clear.

## Postgres internals

- **PostgreSQL 9.5 release notes** (2016-01-07): https://www.postgresql.org/docs/release/9.5.0/. Context for when SKIP LOCKED arrived.
- **[PostgreSQL documentation on SELECT](https://www.postgresql.org/docs/current/sql-select.html)** — the formal semantics of `FOR UPDATE`, `SKIP LOCKED`, `NOWAIT`.
- **[Postgres NOTIFY docs](https://www.postgresql.org/docs/current/sql-notify.html)**. Payload size, transactional semantics.
- **Bruce Momjian's slides on MVCC**: http://momjian.us/main/writings/pgsql/mvcc.pdf. Essential background for understanding what `FOR UPDATE` is doing mechanically.
- **[Citus blog on SKIP LOCKED](https://www.citusdata.com/blog/2016/03/15/skip-locked-in-postgresql-9-5/)** (when it was new).

## Broader distributed-systems reading

- **Designing Data-Intensive Applications** (Martin Kleppmann). The chapter on message brokers is excellent; so is the one on replication and consistency.
- **[The Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html)** (microservices.io). The trick for atomically committing a DB change and a message enqueue.
- **[Patterns of Distributed Systems](https://martinfowler.com/articles/patterns-of-distributed-systems/)** (Martin Fowler et al.). Lease / heartbeat / quorum — all have entries.

## Closing reading list

If you only do one of these: read Marc Brooker's "Exponential Backoff and Jitter" post, then skim pg-boss's source. The post gives you the math. The source gives you a real, production, ~1,200-line implementation of the pattern you just built in this lab. The two together cement everything.
