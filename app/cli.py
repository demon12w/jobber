"""Small CLI: start worker / reaper, submit test jobs, run crash scenarios."""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Optional

import typer

from app.db.session import session_scope
from app.queue.enqueue import enqueue
from app.queue.notify import notify_new_job

app = typer.Typer(no_args_is_help=True, add_completion=False)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


@app.command()
def worker(
    queues: list[str] = typer.Option(["default"], "--queue", help="queue name(s) to consume"),
    no_listen: bool = typer.Option(False, "--no-listen", help="disable LISTEN/NOTIFY, pure polling"),
) -> None:
    """Start one worker process."""
    from app.workers.worker import run_worker

    asyncio.run(run_worker(queues=queues, use_listen_notify=not no_listen))


@app.command()
def reaper() -> None:
    """Start the reaper process (requeues jobs whose leases expired)."""
    from app.workers.reaper import run_reaper

    asyncio.run(run_reaper())


@app.command()
def submit(
    handler: str,
    payload: str = typer.Option("{}", "--payload", help="JSON string"),
    queue: str = typer.Option("default"),
    priority: int = typer.Option(0),
    max_attempts: Optional[int] = typer.Option(None, "--max-attempts"),
    delay: Optional[float] = typer.Option(None, "--delay", help="seconds from now"),
    count: int = typer.Option(1, "--count", help="enqueue N copies"),
) -> None:
    """Enqueue one or more jobs."""
    data = json.loads(payload)

    async def _go() -> list[uuid.UUID]:
        ids: list[uuid.UUID] = []
        async with session_scope() as session:
            for _ in range(count):
                jid = await enqueue(
                    session,
                    handler,
                    data,
                    delay_seconds=delay,
                    max_attempts=max_attempts,
                    queue=queue,
                    priority=priority,
                )
                ids.append(jid)
            await notify_new_job(session, queue)
        return ids

    ids = asyncio.run(_go())
    for i in ids:
        typer.echo(str(i))


@app.command("crash-test")
def crash_test(
    mode: str = typer.Option("raise", help="raise|raise_nonretry|exit|timeout|flaky|ok"),
    count: int = typer.Option(10, "--count"),
    max_attempts: int = typer.Option(3, "--max-attempts"),
    sleep: float = typer.Option(30, help="for mode=timeout"),
    fail_rate: float = typer.Option(0.5, help="for mode=flaky"),
) -> None:
    """Enqueue crashy jobs for the Phase 11 crash harness."""
    payload = {"mode": mode, "sleep": sleep, "fail_rate": fail_rate}

    async def _go() -> list[uuid.UUID]:
        ids: list[uuid.UUID] = []
        async with session_scope() as session:
            for _ in range(count):
                jid = await enqueue(
                    session,
                    "crashy",
                    payload,
                    max_attempts=max_attempts,
                )
                ids.append(jid)
            await notify_new_job(session, "default")
        return ids

    for i in asyncio.run(_go()):
        typer.echo(str(i))


@app.command()
def api(host: str = "127.0.0.1", port: int = 8000) -> None:
    """Start the FastAPI submit/inspect server."""
    import uvicorn

    uvicorn.run("app.api.submit:app", host=host, port=port, reload=False)


@app.command()
def stats() -> None:
    """Print job counts by state."""
    from sqlalchemy import func, select

    from app.models.job import Job

    async def _go() -> dict:
        async with session_scope() as session:
            result = await session.execute(
                select(Job.state, func.count().label("n")).group_by(Job.state)
            )
            return {row.state.value: row.n for row in result}

    print(json.dumps(asyncio.run(_go()), indent=2))


if __name__ == "__main__":
    app()
