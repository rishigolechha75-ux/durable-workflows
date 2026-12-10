"""Example application: an order-fulfilment saga.

    reserve stock -> charge card -> wait (durable timer) -> ship
    if shipping fails permanently: refund + release stock (compensation)

Run a worker for it with:  python -m dwf worker --app examples.orders
"""
from __future__ import annotations

from dwf import ActivityFailure, NonRetryableError, Registry, RetryPolicy

from .ledger import get_ledger

registry = Registry()

FAST_RETRY = RetryPolicy(max_attempts=4, initial=0.05, coefficient=2.0, maximum=1.0)


# ----------------------------------------------------------------- activities
@registry.activity
def reserve_stock(actx, order_id: str, qty: int) -> str:
    get_ledger().apply("reserve", actx.workflow_id, qty, actx.idempotency_key)
    return f"res-{order_id}"


@registry.activity
def release_stock(actx, order_id: str, qty: int) -> str:
    get_ledger().apply("release", actx.workflow_id, -qty, actx.idempotency_key)
    return "released"


@registry.activity
def charge_card(actx, order_id: str, amount: int) -> str:
    get_ledger().apply("charge", actx.workflow_id, amount, actx.idempotency_key)
    return f"ch-{order_id}"


@registry.activity
def refund(actx, order_id: str, amount: int) -> str:
    get_ledger().apply("refund", actx.workflow_id, -amount, actx.idempotency_key)
    return "refunded"


@registry.activity
def ship(actx, order_id: str, address: str) -> str:
    if address == "nowhere":
        raise NonRetryableError("undeliverable address")
    get_ledger().apply("ship", actx.workflow_id, 1, actx.idempotency_key)
    return f"trk-{order_id}"


# ------------------------------------------------------------------ workflows
@registry.workflow
def order(ctx, req: dict):
    """Saga with compensation. Returns a summary dict."""
    oid, qty, amount = req["order_id"], req["qty"], req["amount"]
    opts = {"retry": FAST_RETRY, "timeout": req.get("activity_timeout", 30.0)}
    reservation = yield ctx.activity("reserve_stock", oid, qty, **opts)
    charge = yield ctx.activity("charge_card", oid, amount, **opts)
    yield ctx.sleep(req.get("delay", 1.0))
    try:
        tracking = yield ctx.activity("ship", oid, req.get("address", "home"), **opts)
    except ActivityFailure as exc:
        yield ctx.gather(
            ctx.activity("refund", oid, amount, **opts),
            ctx.activity("release_stock", oid, qty, **opts),
        )
        return {"status": "compensated", "reason": exc.message}
    return {"status": "shipped", "reservation": reservation, "charge": charge, "tracking": tracking}


@registry.workflow
def approval(ctx, req: dict):
    """Human-in-the-loop: wait for an 'approve' signal before charging."""
    decision = yield ctx.wait_signal("approve")
    if not decision.get("ok"):
        return {"status": "rejected"}
    yield ctx.activity("charge_card", req["order_id"], req["amount"], retry=FAST_RETRY)
    return {"status": "charged"}


@registry.workflow
def chain(ctx, n: int):
    """n sequential activities; used to measure replay cost vs history length."""
    total = 0
    for i in range(n):
        total += yield ctx.activity("add_one", i)
    return total


@registry.activity
def add_one(actx, i: int) -> int:
    return 1
