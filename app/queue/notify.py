"""LISTEN/NOTIFY push-mode wakeups.

See docs/12_listen_notify.md. The NOTIFY is fired after an enqueue commits;
the listener is a dedicated asyncpg connection (NOT through the SQLAlchemy
pool, because LISTEN requires a long-lived connection).
"""
from __future__ import annotations

import asyncio
import logging
from urllib.parse import urlparse

import asyncpg
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings

log = logging.getLogger(__name__)

CHANNEL = "jobs_new"


async def notify_new_job(session: AsyncSession, queue_name: str) -> None:
    await session.execute(text(f"NOTIFY {CHANNEL}, :payload"), {"payload": queue_name})


def _asyncpg_dsn() -> str:
    """Strip the `+asyncpg` SQLAlchemy driver suffix for raw asyncpg."""
    url = settings.database_url
    if url.startswith("postgresql+asyncpg://"):
        url = "postgresql://" + url[len("postgresql+asyncpg://") :]
    parsed = urlparse(url)
    assert parsed.scheme == "postgresql", parsed.scheme
    return url


class NotifyListener:
    """A one-connection listener that sets an asyncio Event whenever a relevant
    NOTIFY arrives. Workers wait on the event with a timeout to combine push
    wakeups with periodic polling."""

    def __init__(self, queues: list[str]) -> None:
        self.queues = set(queues)
        self.event = asyncio.Event()
        self._conn: asyncpg.Connection | None = None
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        self._conn = await asyncpg.connect(_asyncpg_dsn())
        await self._conn.add_listener(CHANNEL, self._on_notify)
        self._task = asyncio.create_task(self._keep_alive())
        log.info("NotifyListener started on channel=%s queues=%s", CHANNEL, self.queues)

    def _on_notify(self, _conn, _pid, _channel, payload: str) -> None:
        if not self.queues or payload in self.queues:
            self.event.set()

    async def _keep_alive(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=30)
            except asyncio.TimeoutError:
                pass

    async def wait(self, timeout: float) -> bool:
        """Returns True if an event fired, False on timeout."""
        self.event.clear()
        try:
            await asyncio.wait_for(self.event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
        if self._conn:
            try:
                await self._conn.remove_listener(CHANNEL, self._on_notify)
            except Exception:
                pass
            await self._conn.close()
