import asyncio

from app.handlers.registry import HandlerContext, register

CHARGES: list[dict] = []


@register("charge_card")
async def charge_card(payload: dict, ctx: HandlerContext) -> None:
    """Deliberately NON-idempotent — appends to an in-memory ledger every call.

    Demonstrates the double-charge bug you get with at-least-once delivery when
    you forget to design handlers for idempotency. See docs/09_idempotency.md.
    """
    amount = payload["amount"]
    token = payload["token"]
    await asyncio.sleep(0.1)
    CHARGES.append({"amount": amount, "token": token, "job_id": str(ctx.job_id)})
    print(
        f"[charge_card] job={ctx.job_id} attempt={ctx.attempts} "
        f"amount={amount} token={token} (total charges={len(CHARGES)})"
    )
