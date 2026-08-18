# SOLUTION

Every fix below has a test committed immediately before it that fails against
the parent commit. `git log` reads in that order.

## What was broken

| Symptom | Cause | Fix |
| --- | --- | --- |
| Duplicate call records, counts drifting up | `EventExists` then `InsertEvent` is check-then-act, and `events.event_id` had a plain index, so any redelivery passing the check before another committed was counted again. 16 simultaneous deliveries gave 16 rows and 16x the totals. | Unique index in `002`, and `RecordDelivery` inserts with `ON CONFLICT DO NOTHING` and applies side effects only when the command tag reports a row |
| Counts silently wrong, forever | The three writes were not one transaction. A failure after `InsertEvent` left the event stored and the aggregates untouched, and the retry was then discarded by the exists check | All three commit in one transaction |
| Recordings never processed, nothing logged | The job captured `r.Context()`, cancelled the instant the handler returned, so pgx refused the `UPDATE`, and `// TODO: handle` ate the error | `context.WithoutCancel` with a 30s deadline of its own, and the failure is logged |
| In-flight work lost on deploy | Recording goroutines were untracked. `srv.Shutdown` drains handlers, which had already returned. With a realistic 5s job, 20 of 20 acknowledged events died on SIGTERM | `Service.Shutdown` waits on a `WaitGroup` covering ingestion and recording work; late deliveries get 503 and the provider retries them against the next process |
| Stats read zero after a restart | The endpoint answers from process memory, which starts empty, and nothing loaded `account_stats`. Endpoint said 3 before a restart and 0 after, with 3 still in Postgres | `WarmStats` at startup, and `main` exits if it fails rather than serving wrong numbers |
| Counts drifting, process aborts under load | `Cache.Record` took no lock while `Cache.Get` took a read lock. This does not merely lose increments, it kills the process with `fatal error: concurrent map writes` | `Record` takes the write lock |

Not broken but unbounded: one goroutine per delivery with no ceiling can hold
more Postgres connections than the pool has and starve ingestion. Concurrent
recording jobs are now capped at 64.

## Why this deduplication strategy

`event_id` is unique in Postgres, and the insert that wins the conflict is the
same transaction that upserts the call and increments the aggregate. Dedup and
side effects therefore commit together or not at all. Idempotency is a property
of one atomic write rather than an agreement between two systems, which is why
I did not use the Redis that was already wired up.

What I considered instead:

- **Redis `SETNX` as the gate.** The marker and the data commit separately. If
  `SETNX` succeeds and the process dies before the Postgres commit, the
  redelivery is rejected as a duplicate while nothing was ever stored, and the
  event is lost for good. Committing first and setting the key after makes the
  key redundant. Redis is also not durable by default, so a flush re-admits
  every event.
- **An in-process lock.** Works for one replica and fails the moment there are
  two.
- **`SELECT ... FOR UPDATE` or an advisory lock.** Correct, but it is a second
  round trip and a lock to hold for a guarantee the unique index already gives
  for free.
- **Redis as a pre-filter in front of Postgres.** A reasonable optimisation at
  much higher volume, but at current traffic it buys no correctness and adds a
  failure mode to reason about.

The cost is one wasted insert attempt per redelivery, which is what the
provider's retry semantics ask us to absorb.

The in-memory cache is the one write that cannot join the transaction. It is
only ever updated on the path that committed, so it can lag the durable copy
but never exceed it, and startup reloads it from Postgres.

## At 10,000 webhooks per second

Today each delivery is one transaction of three statements, so 10k/s means
about 30k statements/s plus a goroutine per recording. That is past what a
single primary will do with per-event writes.

- **Accept and enqueue.** Validate, append to a durable log partitioned by
  `account_id` (Kafka, NATS or Redis Streams), and return 200. Ingestion
  becomes a consumer that batches.
- **Batch the writes.** `COPY` events in batches per partition, with the events
  table hash-partitioned on `event_id` so the unique index stays local to a
  partition. A Redis Bloom filter in front skips the obvious redeliveries
  before they cost a database round trip, with the index still the authority.
- **Stop updating one aggregate row per event.** One row per account is hot-row
  contention at this rate. Either `HINCRBY` in Redis flushed periodically, or
  append deltas to an insert-only table and roll them up.
- **Read stats through the cache, not into it.** The `AllAccountStats` scan at
  startup is fine for thousands of accounts and wrong for millions; a
  read-through cache keyed by account replaces it.
- **Move recordings out of the API process** into their own consumer with
  retries and a dead-letter queue. Deploys then drain nothing, which is a
  better answer than draining well.
- **Operationally:** pgbouncer in front of the pool, retention on `events`, and
  per-account backpressure so one noisy tenant cannot starve the rest.

## What I would do next

- `Store.IncrementAccountStats` and `Cache.Record` are both documented as
  folding "one completed call", but ingestion counts `failed` and `no_answer`
  as well. I left the behaviour alone because the reported drift is explained
  by the duplicates, and quietly redefining a dashboard metric is not a fix. It
  needs one question answered.
- `UpsertCall` overwrites status and duration unconditionally, so an
  out-of-order redelivery of an older event can regress a call record. Guarding
  it would mean storing `occurred_at` on `calls`, which is carried on the event
  today but never persisted.
- Recording failures are logged but not retried. The queue above is the real
  answer; a retry loop inside the process would only move the problem.
- Auth, signature verification and rate limiting are out of scope per the
  brief and untouched. Worth noting that the endpoint currently trusts any
  caller and reads an unbounded request body.
