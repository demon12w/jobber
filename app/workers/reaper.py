from __future__ import annotations

import asyncio
import logging
import signal

from sqlalchemy import text

from app.config import settings
from app.db.session import session_scope

log = logging.getLogger("reaper")


_REAP_SQL = text(
    """
    UPDATE jobs
    SET state = 'pending',
        leased_until = NULL,
        leased_by = NULL,
        last_error = COALESCE(last_error || E'\\n', '') || 'lease expired',
        lease_version = lease_version + 1,
        updated_at = now()
    WHERE state = 'running'
      AND leased_until < now() - (:grace || ' seconds')::interval
    RETURNING id;
    """
)


class Reaper:
    def __init__(self) -> None:
        self._stop = asyncio.Event()

    def request_stop(self, *_a) -> None:
        log.info("reaper stopping")
        self._stop.set()

    async def run(self) -> None:
        log.info(
            "reaper starting (interval=%ss grace=%ss)",
            settings.reaper_interval_seconds,
            settings.reaper_grace_seconds,
        )
        while not self._stop.is_set():
            try:
                n = await self._reap_once()
                if n:
                    log.warning("reaper requeued %d expired-lease jobs", n)
            except Exception as exc:  # noqa: BLE001
                log.exception("reaper tick failed: %s", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=settings.reaper_interval_seconds)
            except asyncio.TimeoutError:
                pass
        log.info("reaper stopped")

    async def _reap_once(self) -> int:
        async with session_scope() as session:
            result = await session.execute(
                _REAP_SQL, {"grace": settings.reaper_grace_seconds}
            )
            rows = result.fetchall()
            return len(rows)


async def run_reaper() -> None:
    r = Reaper()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, r.request_stop)
        except NotImplementedError:
            signal.signal(sig, r.request_stop)
    await r.run()
