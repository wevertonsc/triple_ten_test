# AI Notes

## A prompt I used
> "In a Redis Streams consumer group, when should I `XACK` a message if processing calls
> an external, non-idempotent payment API that can fail or hang? Show the loop with retries
> and reclaiming of pending messages after a consumer crash."

## Something the AI got wrong — and how I caught it
The draft it produced **acked the message right after `XREADGROUP`, before charging** ("ack
early so the loop keeps moving, then process"). That is the single most dangerous mistake for
this system: an ack removes the message from the Pending Entries List, so if the worker dies
between the ack and a successful charge, the order is **gone** — no redelivery, silent
under-charge, exactly the "lost orders" failure `check.py` is built to catch. I inverted it:
**process first, commit to the ledger, then ack** — so a crash leaves the message pending and
it gets reclaimed via `XAUTOCLAIM`.

Two follow-on corrections the AI missed: (1) its retry loop had **no timeout**, and it set the
timeout *below* the provider's slow path when asked — but with a non-idempotent payments API,
timing out a slow-but-successful call and retrying **double-charges**, so the timeout must sit
*above* downstream p99, not under it. (2) At-least-once delivery makes reprocessing inevitable,
so acking-after-processing still needs an **idempotent effect**; I added the atomic Lua
dedup+increment keyed on `order_id`. "Ack late" and "idempotent commit" are two different
guarantees and the system needs both — the AI conflated them.
