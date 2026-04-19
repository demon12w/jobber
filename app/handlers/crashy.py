import asyncio
import os
import random

from app.handlers.registry import HandlerContext, register
from app.queue.errors import NonRetryable


@register("crashy")
async def crashy(payload: dict, ctx: HandlerContext) -> None:
    """Handler used by the crash-simulation harness (Phase 11).

    mode:
      "raise"       — raise a random exception
      "raise_nonretry" — raise NonRetryable, goes straight to `dead`
      "exit"        — os._exit(1), hard-kills the worker process
      "timeout"     — sleep past the lease (tests lease expiry + reaper)
      "flaky"       — raise with probability `fail_rate`
      "ok"          — no-op (control case)
    """
    mode = payload.get("mode", "ok")
    if mode == "raise":
        raise RuntimeError(f"crashy raised on attempt {ctx.attempts}")
    if mode == "raise_nonretry":
        raise NonRetryable("bad payload; do not retry")
    if mode == "exit":
        print(f"[crashy] job={ctx.job_id} hard-exiting worker on attempt {ctx.attempts}")
        os._exit(1)
    if mode == "timeout":
        sleep_for = payload.get("sleep", 30)
        print(f"[crashy] job={ctx.job_id} sleeping {sleep_for}s past lease")
        await asyncio.sleep(sleep_for)
        return
    if mode == "flaky":
        fail_rate = payload.get("fail_rate", 0.5)
        if random.random() < fail_rate:
            raise RuntimeError(f"flaky failure attempt {ctx.attempts}")
        return
    print(f"[crashy] job={ctx.job_id} ok")
