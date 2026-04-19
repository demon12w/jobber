import asyncio
import random

from app.handlers.registry import HandlerContext, register


class TemporaryEmailError(Exception):
    pass


@register("send_email")
async def send_email(payload: dict, ctx: HandlerContext) -> None:
    to = payload.get("to", "someone@example.com")
    subject = payload.get("subject", "(no subject)")
    fail_rate = payload.get("fail_rate", 0.0)
    await asyncio.sleep(0.2)
    if random.random() < fail_rate:
        raise TemporaryEmailError(f"SMTP flaked sending to {to}")
    print(f"[send_email] job={ctx.job_id} attempt={ctx.attempts} to={to} subject={subject!r}")
