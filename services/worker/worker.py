"""Order worker (production-grade).

Consumes orders from a Redis Stream and charges the customer via a flaky payments
provider, recording the result in the ledger. The prototype this replaces was naive:
it used a raw ``XREAD`` from ``$`` (no acknowledgement, no redelivery -> orders lost on
restart) and incremented the ledger once per *delivery* (no idempotency -> duplicates
double-charged). This version is built to stay correct under the three hostile conditions
the README calls out: duplicate deliveries, worker restarts, and a failing downstream.

Design in one breath:

  * **Delivery: at-least-once** via a Redis *consumer group* (``XREADGROUP`` + ``XACK``).
    A message is only acked after it is durably reflected in the ledger, so a crash
    between charge and commit leaves the message in the group's Pending Entries List
    (PEL) to be reclaimed and retried. Nothing is read from ``$``; the group is created
    at ``0`` so a backlog produced before the worker started is still processed.

  * **Consistency: effectively-once on the ledger.** At-least-once delivery means the
    same order can be processed more than once, so the *effect* must be idempotent. A
    single server-side Lua script atomically (a) checks a per-``order_id`` dedup marker
    and (b) increments the ledger + processed_count, all-or-nothing. Re-processing an
    order that already committed is a no-op.

  * **Failure handling:** per-attempt timeout, bounded exponential backoff with full
    jitter, transient vs. permanent classification, a dead-letter stream for poison
    messages, and PEL reclaim so a transient failure that outlives the in-process retry
    budget is retried later instead of being lost.

See docs/ADR.md for the reasoning and the tradeoffs.
"""
import json
import os
import random
import signal
import socket
import sys
import time
import uuid

import redis
import requests

# --- Configuration (all overridable via env for ops / tuning) ----------------------
REDIS_URL = os.environ["REDIS_URL"]
PAYMENTS_URL = os.environ["PAYMENTS_URL"]

ORDERS_STREAM = os.environ.get("ORDERS_STREAM", "orders")
GROUP = os.environ.get("CONSUMER_GROUP", "order-workers")
# A unique consumer name so each replica owns its own PEL.
CONSUMER = os.environ.get("CONSUMER_NAME", f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}")
DLQ_STREAM = os.environ.get("DLQ_STREAM", "orders:dlq")

# How many messages to pull per read, and how long to block waiting for them.
BATCH = int(os.environ.get("BATCH_SIZE", "10"))
BLOCK_MS = int(os.environ.get("BLOCK_MS", "5000"))

# Per-attempt HTTP timeout for /charge. Must sit ABOVE the provider's known slow path
# (SLOW_SECONDS=5 in this exercise): timing out a slow-but-successful call and retrying
# it would double-charge a non-idempotent provider. See ADR "Failure handling".
REQUEST_TIMEOUT = float(os.environ.get("REQUEST_TIMEOUT", "10"))

# In-process retry budget for transient charge failures.
MAX_ATTEMPTS = int(os.environ.get("MAX_ATTEMPTS", "5"))
BACKOFF_BASE = float(os.environ.get("BACKOFF_BASE", "0.2"))   # seconds
BACKOFF_CAP = float(os.environ.get("BACKOFF_CAP", "3.0"))     # seconds

# Reclaim: messages pending (read but unacked) longer than this are assumed to belong to
# a dead/stuck consumer and are re-claimed by us. Kept well above a normal charge so we
# never steal a message a healthy peer is still working.
RECLAIM_MIN_IDLE_MS = int(os.environ.get("RECLAIM_MIN_IDLE_MS", "30000"))
# A message redelivered more times than this is treated as poison -> dead-letter.
MAX_DELIVERIES = int(os.environ.get("MAX_DELIVERIES", "8"))

# decode_responses=True -> str in/out. health_check_interval + retry make the long-lived
# connection survive idle drops without us hand-rolling reconnection everywhere.
r = redis.from_url(
    REDIS_URL,
    decode_responses=True,
    socket_keepalive=True,
    health_check_interval=30,
    retry_on_timeout=True,
)

_session = requests.Session()


def log(event, **fields):
    """Tiny structured logger: one JSON object per line, greppable in `compose logs`."""
    print(json.dumps({"ts": round(time.time(), 3), "event": event, "consumer": CONSUMER,
                       **fields}), flush=True)


# --- Idempotent commit -------------------------------------------------------------
# Atomic, server-side: only the FIRST commit for a given order_id moves the ledger.
# Returns 1 if this call applied the charge, 0 if it was a duplicate (already counted).
# This is what makes the system effectively-once on the ledger regardless of how many
# times the message is delivered or how many workers race on it.
_COMMIT_LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
redis.call('SET', KEYS[1], ARGV[2])
redis.call('INCRBY', KEYS[2], ARGV[1])
redis.call('INCR', KEYS[3])
return 1
"""
_commit = r.register_script(_COMMIT_LUA)


def already_processed(order_id):
    return r.exists(f"processed:{order_id}") == 1


def commit(order):
    """Atomically dedup + update the ledger. Idempotent on order_id."""
    return _commit(
        keys=[
            f"processed:{order['order_id']}",
            f"ledger:{order['customer_id']}",
            "processed_count",
        ],
        args=[order["amount_cents"], order["order_id"]],
    )


class PermanentError(Exception):
    """Charge failed in a way that retrying cannot fix (e.g. 4xx). -> dead-letter."""


def charge(order):
    """Call the flaky payments provider with timeout, bounded backoff + jitter.

    Raises ``PermanentError`` for non-retryable responses (4xx), or a ``requests``
    exception / RuntimeError if the transient retry budget is exhausted (the caller
    then leaves the message unacked so it is redelivered later).
    """
    # We pass an idempotency key even though THIS provider ignores it: it is the correct
    # contract for a real provider and makes a retry after an ambiguous timeout safe.
    headers = {"Idempotency-Key": order["order_id"]}
    last_exc = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = _session.post(
                f"{PAYMENTS_URL}/charge",
                json={"order_id": order["order_id"], "amount_cents": order["amount_cents"]},
                headers=headers,
                timeout=REQUEST_TIMEOUT,
            )
            if resp.status_code == 200:
                return
            if 400 <= resp.status_code < 500:
                # Client error: the request itself is bad. Retrying is pointless.
                raise PermanentError(f"{resp.status_code}: {resp.text[:200]}")
            # 5xx / anything else: transient provider error -> retry.
            last_exc = RuntimeError(f"charge {resp.status_code}")
        except requests.RequestException as exc:
            # Connection error / timeout -> transient.
            last_exc = exc

        if attempt < MAX_ATTEMPTS:
            sleep = min(BACKOFF_CAP, BACKOFF_BASE * (2 ** (attempt - 1)))
            time.sleep(random.uniform(0, sleep))  # full jitter
            log("charge_retry", order_id=order["order_id"], attempt=attempt,
                error=str(last_exc))
    raise last_exc if last_exc else RuntimeError("charge failed")


def dead_letter(msg_id, raw, reason):
    """Park a message we cannot process so it stops blocking the pipeline."""
    r.xadd(DLQ_STREAM, {"data": raw.get("data", ""), "reason": reason,
                        "src_id": msg_id, "ts": str(time.time())})
    log("dead_letter", msg_id=msg_id, reason=reason)


def handle(msg_id, fields, delivery_count):
    """Process one delivery. Returns True if it should be ACKed, False to leave pending.

    Never raises: a single bad message must not halt the consumer loop.
    """
    raw = fields or {}
    try:
        order = json.loads(raw["data"])
    except (KeyError, json.JSONDecodeError) as exc:
        dead_letter(msg_id, raw, f"undecodable: {exc}")
        return True  # ack: it will never succeed, parking it is the right move

    order_id = order.get("order_id")

    # Fast path: an order we already committed (a duplicate, or a redelivery of a
    # message we acked-after-commit) needs no charge and no ledger change.
    if order_id and already_processed(order_id):
        log("duplicate_skip", order_id=order_id, msg_id=msg_id)
        return True

    # A message that keeps coming back is poison; stop the loop bleeding on it.
    if delivery_count > MAX_DELIVERIES:
        dead_letter(msg_id, raw, f"max_deliveries_exceeded ({delivery_count})")
        return True

    try:
        charge(order)
    except PermanentError as exc:
        dead_letter(msg_id, raw, f"permanent_charge_error: {exc}")
        return True
    except Exception as exc:  # transient budget exhausted
        # Do NOT ack: keep it in the PEL so it is reclaimed and retried later. With a
        # ~70% per-attempt success rate, redelivery makes eventual success a certainty.
        log("charge_exhausted", order_id=order_id, msg_id=msg_id, error=str(exc))
        return False

    applied = commit(order)
    log("processed" if applied else "commit_was_duplicate",
        order_id=order_id, customer_id=order.get("customer_id"), msg_id=msg_id)
    return True  # charge succeeded and ledger is consistent -> safe to ack


def ensure_group():
    """Create the consumer group at 0 (process any backlog) if it does not exist."""
    try:
        r.xgroup_create(ORDERS_STREAM, GROUP, id="0", mkstream=True)
        log("group_created", group=GROUP)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def delivery_count_of(msg_id):
    info = r.xpending_range(ORDERS_STREAM, GROUP, min=msg_id, max=msg_id, count=1)
    return info[0]["times_delivered"] if info else 1


def reclaim_batch():
    """Reclaim messages stuck in another consumer's PEL (e.g. after a crash/restart).

    Returns a list of (msg_id, fields, delivery_count). XAUTOCLAIM hands a message to us
    and bumps its delivery count; we look the count up via XPENDING for poison detection.
    """
    try:
        result = r.xautoclaim(
            ORDERS_STREAM, GROUP, CONSUMER, min_idle_time=RECLAIM_MIN_IDLE_MS,
            start_id="0-0", count=BATCH,
        )
    except redis.ResponseError as exc:
        log("xautoclaim_error", error=str(exc))
        return []
    # redis-py returns (cursor, claimed) on Redis 6 and (cursor, claimed, deleted) on 7.
    claimed = result[1]
    out = []
    for msg_id, fields in claimed:
        if fields is None:  # message was deleted from the stream meanwhile
            r.xack(ORDERS_STREAM, GROUP, msg_id)
            continue
        out.append((msg_id, fields, delivery_count_of(msg_id)))
    return out


_running = True


def _stop(signum, _frame):
    global _running
    log("shutdown_signal", signal=signum)
    _running = False


def main():
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    ensure_group()
    log("worker_started", group=GROUP, stream=ORDERS_STREAM)

    while _running:
        try:
            # 1) Recover anything a dead/restarted peer left half-done.
            for msg_id, fields, dcount in reclaim_batch():
                if handle(msg_id, fields, dcount):
                    r.xack(ORDERS_STREAM, GROUP, msg_id)

            # 2) Read fresh, never-delivered messages for this group.
            resp = r.xreadgroup(GROUP, CONSUMER, {ORDERS_STREAM: ">"},
                                count=BATCH, block=BLOCK_MS)
            if not resp:
                continue
            for _stream, messages in resp:
                for msg_id, fields in messages:
                    if not _running:
                        break
                    if handle(msg_id, fields, 1):
                        r.xack(ORDERS_STREAM, GROUP, msg_id)
        except redis.ConnectionError as exc:
            # A Redis blip should pause us, not kill us. redis-py reconnects on next call.
            log("redis_connection_error", error=str(exc))
            time.sleep(1)
        except Exception as exc:  # never let the loop die on an unexpected error
            log("loop_error", error=repr(exc))
            time.sleep(0.5)

    log("worker_stopped")
    sys.exit(0)


if __name__ == "__main__":
    main()
