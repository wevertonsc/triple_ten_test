# ADR-001: Effectively-once order→payment processing on Redis Streams

## Status
Accepted — implemented in `services/worker/worker.py`.

## Context
An order→payment pipeline (producer → Redis Stream → worker → flaky payments → ledger).
The ledger — total cents charged per customer — is the correctness surface that
`scripts/check.py` gates on: every customer must be charged *exactly* what they ordered.

The system has to survive three real conditions, all present in the load/check harness:

* **Duplicate deliveries** — `load.py` re-sends 10 of 50 orders with the same `order_id`
  (at-least-once upstreams: client retries, LB redrives).
* **Worker restarts** — the worker can die mid-drain (`docker compose restart worker`,
  or a hard crash) and must lose nothing.
* **A flaky downstream** — payments returns 500 on ~30% of calls and hangs 5 s on ~10%.

The prototype failed all three. It read the stream with `XREAD` from `$`, so it only saw
messages published *after* it subscribed and had **no acknowledgement or redelivery** —
a restart silently dropped everything in flight. It incremented the ledger once per
*delivery* with **no idempotency** — duplicates double-charged. And `resp.raise_for_status()`
ran with **no handler**, so the first 500 crashed the process. Measured: the prototype
charged **300 / 5000** before dying on a 500 and losing the remaining 47 orders.

## Decision

### Delivery & consistency semantics — at-least-once delivery, effectively-once *effect*
Exactly-once delivery across a broker and an external payments call is not achievable
(the worker can always die in the gap between "charged" and "recorded"). So I chose the
only honest option: **at-least-once delivery, made effectively-once on the ledger through
idempotency.** The consumer must therefore guarantee that *processing the same `order_id`
twice changes the ledger once.*

Mechanically this is a Redis **consumer group** (`XREADGROUP` + `XACK`):

* The group is created at id `0` (`MKSTREAM`), so a backlog produced before the worker
  ever started is still delivered — no dependence on `$`.
* A message is **acked only after** the charge is committed to the ledger. A crash in the
  gap leaves it in the group's Pending Entries List (PEL); it is reclaimed and retried
  rather than lost.

### Idempotency
One server-side **Lua script** runs the dedup check and the ledger write atomically:
`if not EXISTS processed:{order_id} then SET processed:{order_id}; INCRBY ledger:{cust};
INCR processed_count end`. Because it executes as a single Redis operation, the
check-and-increment cannot interleave — only the *first* commit for an `order_id` moves
the ledger, even with concurrent workers racing a redelivered message. The key is
`order_id`; state lives in Redis next to the ledger so dedup and effect share one
consistency domain (no cross-store dual-write). The race avoided is the classic
read-modify-write: a plain `GET`/`INCRBY` in app code would let two deliveries both see
"not processed" and both increment.

We also send `Idempotency-Key: {order_id}` to payments. *This* provider ignores it, but
it is the correct contract for a real one and is what makes a retry-after-timeout safe.

### Failure handling
* **Timeout:** per-attempt HTTP timeout of 10 s, set deliberately *above* the provider's
  5 s slow path. Timing out a slow-but-successful call and retrying it would double-charge
  a non-idempotent provider — the timeout must exceed downstream p99, not sit under it.
* **Retries/backoff:** transient failures (5xx, connection error, timeout) retry in-process
  up to 5× with exponential backoff + **full jitter** (avoids retry storms).
* **Transient vs permanent:** 5xx / network = transient → retry. 4xx = permanent → it will
  never succeed; route to dead-letter. Undecodable payload = permanent → dead-letter.
* **Budget exhausted:** if in-process retries run out, the message is **not acked** — it
  stays in the PEL and is reclaimed/retried later, so a long downstream outage degrades
  latency, not correctness.
* **Poison messages:** `XAUTOCLAIM` reclaims messages idle in a dead consumer's PEL; one
  redelivered more than `MAX_DELIVERIES` (8) is parked on the `orders:dlq` stream so it
  cannot wedge the pipeline. One bad message never halts the loop — `handle()` never raises.

Result: 4/4 local runs PASS (5000/5000), including hard-killing the worker mid-drain; logs
show exactly 50 `processed` + 10 `duplicate_skip`, 0 lost, 0 double-charged.

## Tradeoffs & alternatives

### Build vs adopt: Redis Streams vs Kafka / SQS
Redis Streams is the right call **here** and up to ~O(10k msg/s) on one stream: consumer
groups, PEL, and `XAUTOCLAIM` give at-least-once + redelivery without new infrastructure,
and the ledger already lives in Redis. I would switch when one of these bites: **durability**
(Redis is memory-first; an un-snapshotted crash can lose recent entries — Kafka/SQS persist
by default); **retention/replay** (Streams must be trimmed to bound memory, so long replay
windows hurt); **partitioned ordering & throughput** beyond a single node (Kafka partitions);
or **fan-out** to many independent consumer groups at scale. Concretely: managed **SQS +
a FIFO/idempotency story** if I want zero-ops and the load is queue-shaped; **Kafka** if I
need durable, partitioned, replayable ordering. The idempotency design carries over
unchanged — it is the part that actually guarantees correctness.

### From CI to CD
CI here is the acceptance gate. To reach continuous delivery: build once, **promote the
same immutable image** (digest-pinned) through dev → stage → prod rather than rebuilding
per env; config via env/secrets, not baked images. Roll out with **canary** for the
stateless producer (shift a small % of traffic, watch error rate/latency, auto-rollback)
and a careful rolling update for the worker — drain on `SIGTERM` (already handled) so
in-flight messages ack before exit; the PEL covers anything that doesn't. I'd run **GitOps
(Argo CD / Flux)**: Git as the source of truth, the cluster reconciled to it, promotions as
PRs — auditable and trivially revertible. Health/readiness probes plus the existing smoke
job become the automated gates between stages.

### Scaling to 100×
First bottleneck is the **single worker**, not Redis. Streams scale horizontally: add worker
replicas in the same group and Redis load-balances across them — the idempotent Lua commit
and per-consumer PEL already make this safe (one caveat below). Next pressure points, in
order: payments throughput/rate limits (add a concurrency cap + circuit breaker so we
back off instead of hammering a struggling provider); the dedup set growing unbounded
(give `processed:*` a TTL longer than the max redelivery window); then Redis single-node
throughput/durability — at which point the broker conversation above kicks in, plus
partitioning the stream by `customer_id` to preserve per-customer order.

## Consequences
**Better:** correct under duplicates, restarts, and downstream failure; failures are
classified, bounded, and observable (structured JSON logs, a DLQ); graceful shutdown.
**Caveat for multi-worker:** `RECLAIM_MIN_IDLE_MS` (30 s) must stay above the maximum time
a *healthy* worker holds a message, or a slow-but-alive peer's message could be reclaimed
and charged twice (ledger stays correct via dedup; real money would not). **Still weak /
next:** payments retries can double-*charge* real money in the crash-after-charge window —
genuinely fixed only by a provider that honours the idempotency key; add a circuit breaker;
TTL the dedup keys; and persist Redis (AOF) or move the ledger to a durable store if the
ledger must survive a Redis crash.
