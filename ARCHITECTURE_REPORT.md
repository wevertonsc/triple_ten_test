# Architecture Report — Order → Payment Pipeline

> This is the long-form companion to `docs/ADR.md`. The ADR is the tight, decision-only
> version; here I actually walk through what was broken, what I changed, why I made the
> calls I made, and the test evidence to back it up.

---

## 1. The short version

The prototype worked on the happy path and nowhere else. The moment you throw real
conditions at it — duplicate deliveries, a worker restart, a payments service that flakes —
it lost orders, double-charged customers, and killed its own process on the first transient
error.

I fixed it by rewriting **only the worker** (`services/worker/worker.py`). I didn't touch
what `scripts/check.py` considers correct. Final state passes cleanly — 5000/5000 cents,
exactly the right amount per customer — even when I `kill -9` the worker halfway through a
run.

| Area | Prototype | Fixed |
|---|---|---|
| Delivery semantics | `XREAD` from `$`, no ACK | Consumer group (`XREADGROUP` + `XACK`) |
| Idempotency | None — duplicates double-charge | `processed:{order_id}` marker + atomic Lua |
| Downstream failure | `raise_for_status()` unhandled → worker dies | Timeout + retry w/ backoff & jitter + classification |
| Worker restart | Loses everything in flight | PEL + `XAUTOCLAIM` re-process what was pending |
| Poison message | Wedges the loop forever | Dead-letter (`orders:dlq`) after N deliveries |
| Observability | `print` on the happy path | Structured JSON log per event |

---

## 2. What was actually wrong

### Bug 1 — Lost messages (delivery semantics)
```python
last_id = "$"                       # only messages that arrive AFTER we subscribe
resp = r.xread({ORDERS_STREAM: last_id}, count=10, block=5000)
```
Reading from `$` is fire-and-forget. No group, no ACK, no pending list. Anything published
before the worker subscribes — or anything in flight when it restarts — is just gone. On
restart the cursor jumps back to `$` and skips right over the gap. That's the exact failure
`check.py` reports as *"orders were lost"*.

### Bug 2 — Double charges (no idempotency)
```python
r.incrby(f"ledger:{order['customer_id']}", order["amount_cents"])
```
`load.py` re-sends 10 orders with the same `order_id` on purpose. Each send is a separate
stream entry, so with no dedup the worker charges again on every delivery. Ledger goes over.
`check.py` fails fast here — and rightly so, because you can't claw back money you already
charged.

### Bug 3 — A flaky downstream takes the whole worker down
```python
resp = requests.post(...); resp.raise_for_status()   # no try/except, no timeout
```
At a 30% error rate, the first 500 raises an `HTTPError` that nobody catches. It bubbles
straight up through `main()` and the process exits. And with no timeout set, the 10% of calls
that hang for 5s can, in the wrong conditions, just sit there.

I ran the original to see it fail for real. It charged **300 out of 5000** and died on the
first 500, dropping the other 47 orders on the floor:
```
total charged: 300   expected: 5000
FAIL: still incorrect after 15s -> orders were lost ...
requests.exceptions.HTTPError: 500 Server Error ... /charge
```

---

## 3. What I changed and why

### 3.1 At-least-once delivery, effectively-once effect
Real talk: end-to-end exactly-once across a broker and an external charge call doesn't exist.
The worker can always die in the gap between "charged the customer" and "wrote it down." So I
went with the only honest option — **deliver at least once, and make the effect on the ledger
idempotent.** That puts the burden on the consumer: processing the same `order_id` twice has
to move the ledger exactly once.

That's a Redis **consumer group**:
- Group created at id `0` (`MKSTREAM`), so it also picks up anything that landed before the
  worker was around. No dependence on `$`.
- We **ACK only after** the ledger's been updated. If the worker dies in between, the message
  stays in the group's **Pending Entries List (PEL)** and gets picked back up. Nothing lost.

### 3.2 Idempotency: one atomic Lua script
This is the part that actually makes the thing correct. A single server-side script does the
check-and-set and the increment as one atomic step:
```lua
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end   -- already done → no-op
redis.call('SET', KEYS[1], ARGV[2])                        -- mark processed:{order_id}
redis.call('INCRBY', KEYS[2], ARGV[1])                     -- ledger:{customer}
redis.call('INCR', KEYS[3])                                -- processed_count
return 1
```
Because it runs as a single Redis operation, there's no window where two deliveries both read
"not processed yet" and both increment — that's the classic read-modify-write race, and it's
gone. Dedup state and the ledger live in the same place, so there's no dual-write across two
systems to keep in sync. Key is the `order_id`, no TTL for now (see §5 on retention).

### 3.3 Handling failures
- **10s per-attempt timeout**, set deliberately *above* the provider's known 5s slow path. If
  you time out a call that was slow-but-succeeding and then retry it, you double-charge a
  provider that isn't idempotent. The timeout has to sit above downstream p99, not below it.
- **Exponential backoff with full jitter**, up to 5 attempts — keeps retries from stampeding.
- **Transient vs permanent:** 5xx / network / timeout is transient, so retry. A 4xx is
  permanent (retrying won't help) → dead-letter. Undecodable payload → dead-letter.
- **Budget exhausted:** if we run out of in-process retries, we **don't ACK**. The message
  goes back through the PEL and gets retried later. A long downstream outage costs you latency,
  not correctness.
- **Poison messages:** `XAUTOCLAIM` reclaims messages stuck in a dead consumer's PEL, and
  anything redelivered more than `MAX_DELIVERIES` times gets parked on `orders:dlq` instead of
  bleeding the pipeline dry.
- **Isolation:** `handle()` never raises. One bad message can't take the loop down.

### 3.4 Idempotency-Key on the way out
We send `Idempotency-Key: {order_id}` to `/charge`. This particular provider ignores it, but
it's the right contract for a real one, and it's what makes a retry-after-an-ambiguous-timeout
safe instead of dangerous.

### 3.5 Running it in the real world
Graceful shutdown on `SIGTERM` (finish the in-flight message and ACK it before exiting — plays
nice with `docker compose restart`), resilient reconnection to Redis, structured JSON logs per
event (`processed`, `duplicate_skip`, `charge_retry`, `dead_letter`, and so on), plus
`restart: unless-stopped` and a `stop_grace_period` in compose.

---

## 4. Test evidence

I stood up a local Redis and reproduced what CI does: the real (flaky, default settings)
payments service, the real producer, the real worker, and the original `load.py` / `check.py`.

| Run | Scenario | Result |
|---|---|---|
| 1 | `kill -9` the worker mid-drain + restart | **PASS** 5000/5000 |
| 2 | `kill -9` mid-drain + restart | **PASS** 5000/5000 |
| 3 | `kill -9` mid-drain + restart | **PASS** 5000/5000 |
| 4 | No kill (clean drain) | **PASS** 5000/5000 |
| baseline | **Original prototype** | **FAIL** 300/5000 (lost orders) |

Typical worker event breakdown on a run with a kill in the middle:
```
processed: 50   duplicate_skip: 10   charge_retry: 20~27   charge_exhausted: 0   dead_letter: 0
```
50 unique orders charged exactly once, 10 duplicates correctly ignored, a couple dozen
transient 500s soaked up by retries, nothing lost, nothing double-charged.

---

## 5. What's still weak, and what I'd do next

- **The real double-charge window:** if the worker charges the customer and then dies *before*
  the commit, the message gets reprocessed and the provider is charged again. The *ledger*
  stays correct thanks to dedup, but real money moved twice. The only real fix is a provider
  that actually honours the idempotency key.
- **Multiple workers:** `RECLAIM_MIN_IDLE_MS` (30s) has to stay above the longest a *healthy*
  worker might hold a message. Set it too low and a slow-but-alive peer can have its message
  stolen and charged twice (again, ledger stays correct, wallet doesn't).
- **Dedup store growth:** give the `processed:*` keys a **TTL** — longer than the widest
  redelivery window — so they don't accumulate forever.
- **Durability:** Redis is memory-first. If the ledger has to survive a Redis crash, turn on
  AOF or move the ledger to a durable store.
- **Backpressure:** add a **circuit breaker** and a concurrency cap on the payments call so we
  ease off when the provider is clearly struggling instead of hammering it.

---

## 6. Build-vs-adopt and scaling (short — full version in the ADR)

Redis Streams is the right tool *here*, and up to roughly O(10k msg/s): consumer groups + PEL
+ `XAUTOCLAIM` give you at-least-once with redelivery and zero new infrastructure. I'd reach
for **Kafka or SQS** once durability, long replay/retention, partitioned ordering, or fan-out
at scale start to bite — and the nice thing is the idempotency logic carries over untouched.
First bottleneck at 100× is the **single worker**: scale it out by adding replicas to the same
group (the Lua commit is already safe for that). After that it's the payments provider's own
limits, then the dedup store with no TTL, and eventually single-node Redis throughput and
durability.
