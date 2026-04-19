import asyncio

from app.handlers.registry import HandlerContext, register


@register("slow", lease_seconds=10)
async def slow(payload: dict, ctx: HandlerContext) -> None:
    """Runs longer than the default lease — demonstrates lease renewal (Phase 7)."""
    total = payload.get("duration", 30)
    step = payload.get("step", 2)
    elapsed = 0.0
    while elapsed < total:
        chunk = min(step, total - elapsed)
        await asyncio.sleep(chunk)
        elapsed += chunk
        if ctx.renew_lease is not None:
            await ctx.renew_lease()
        print(f"[slow] job={ctx.job_id} progress={elapsed:.1f}/{total:.1f}s")
