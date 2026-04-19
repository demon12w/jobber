from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
import uuid
from contextlib import suppress

from app.config import settings
from app.db.session import session_scope
from app.handlers import registry as _registry  # noqa: F401 — load handlers
from app.handlers.registry import HandlerContext, get_handler
from app.queue.claim import (
    claim_one,
    mark_dead,
    mark_failed_no_retry,
    mark_retry,
    mark_succeeded,
    renew_lease,
)
from app.queue.errors import HandlerNotRegistered, NonRetryable
from app.queue.notify import NotifyListener
from app.queue.retry import compute_delay

log = logging.getLogger("worker")


def _make_worker_id() -> str:
    return f"{settings.worker_id_prefix}-{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"


class Worker:
    def __init__(
        self,
        queues: list[str] | None = None,
        *,
        use_listen_notify: bool = True,
        heartbeat: bool = True,
    ) -> None:
        self.worker_id = _make_worker_id()
        self.queues = queues or ["default"]
        self.use_listen_notify = use_listen_notify
        self.heartbeat = heartbeat
        self._stop = asyncio.Event()
        self._listener: NotifyListener | None = None

    def request_stop(self, *_a) -> None:
        log.info("worker=%s received stop signal", self.worker_id)
        self._stop.set()

    async def run(self) -> None:
        log.info("worker=%s starting queues=%s", self.worker_id, self.queues)
        if self.use_listen_notify:
            self._listener = NotifyListener(self.queues)
            try:
                await self._listener.start()
            except Exception as exc:
                log.warning("LISTEN/NOTIFY unavailable (%s); falling back to polling", exc)
                self._listener = None

        try:
            while not self._stop.is_set():
                ran = await self._tick()
                if self._stop.is_set():
                    break
                if not ran:
                    # No work. Wait for a NOTIFY or a polling interval, whichever first.
                    if self._listener is not None:
                        await self._listener.wait(timeout=settings.poll_interval_seconds)
                    else:
                        with suppress(asyncio.TimeoutError):
                            await asyncio.wait_for(
                                self._stop.wait(), timeout=settings.poll_interval_seconds
                            )
        finally:
            if self._listener is not None:
                await self._listener.stop()
            log.info("worker=%s stopped", self.worker_id)

    async def _tick(self) -> bool:
        """One iteration: try to claim and execute a job. Returns True if a
        job was processed, False if the queue was empty."""
        async with session_scope() as session:
            spec_lease = None
            # Claim — this is a short, separate transaction.
            claimed = await claim_one(
                session,
                worker_id=self.worker_id,
                queues=self.queues,
                lease_seconds=settings.default_lease_seconds,
            )
        if claimed is None:
            return False

        log.info(
            "worker=%s claim job=%s handler=%s attempt=%s",
            self.worker_id,
            claimed.id,
            claimed.handler_name,
            claimed.attempts,
        )

        try:
            spec = get_handler(claimed.handler_name)
        except HandlerNotRegistered as exc:
            await self._finish_no_retry(claimed.id, claimed.lease_version, f"unknown handler: {exc}")
            return True

        lease_seconds = spec.lease_seconds or settings.default_lease_seconds
        # Hard timeout on the handler: slightly under lease so we fail fast
        # rather than racing the reaper. See docs/06_leases_and_visibility_timeout.md.
        timeout = max(1.0, lease_seconds - 2)

        async def _renew() -> None:
            async with session_scope() as s:
                await renew_lease(s, claimed.id, claimed.lease_version, lease_seconds=lease_seconds)

        ctx = HandlerContext(job_id=claimed.id, attempts=claimed.attempts, renew_lease=_renew)

        # Optional implicit heartbeat for this particular job.
        heartbeat_task: asyncio.Task | None = None
        if self.heartbeat and spec.lease_seconds:
            heartbeat_task = asyncio.create_task(self._heartbeat_loop(claimed.id, claimed.lease_version, lease_seconds))

        try:
            if spec.lease_seconds:
                # Long-running handler: no outer timeout — rely on heartbeat + handler-level limits.
                await spec.fn(claimed.payload, ctx)
            else:
                await asyncio.wait_for(spec.fn(claimed.payload, ctx), timeout=timeout)
        except NonRetryable as exc:
            await self._finish_dead(claimed.id, claimed.lease_version, f"NonRetryable: {exc}")
        except asyncio.TimeoutError:
            await self._finish_retry_or_dead(
                claimed, error_message=f"handler timeout after {timeout}s"
            )
        except Exception as exc:  # noqa: BLE001
            await self._finish_retry_or_dead(
                claimed, error_message=f"{type(exc).__name__}: {exc}"
            )
        else:
            await self._finish_success(claimed.id, claimed.lease_version)
        finally:
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                with suppress(BaseException):
                    await heartbeat_task

        return True

    async def _heartbeat_loop(self, job_id, lease_version: int, lease_seconds: int) -> None:
        """Implicit heartbeat: bump leased_until periodically while the handler runs."""
        interval = max(1, min(settings.heartbeat_interval_seconds, lease_seconds // 2))
        try:
            while True:
                await asyncio.sleep(interval)
                async with session_scope() as s:
                    renewed = await renew_lease(s, job_id, lease_version, lease_seconds=lease_seconds)
                if renewed is None:
                    log.warning(
                        "worker=%s heartbeat lost job=%s (reaper reclaimed)",
                        self.worker_id,
                        job_id,
                    )
                    return
        except asyncio.CancelledError:
            return

    async def _finish_success(self, job_id, lease_version: int) -> None:
        async with session_scope() as session:
            ok = await mark_succeeded(session, job_id, lease_version)
        if not ok:
            log.warning("worker=%s stale succeed on job=%s (lease lost)", self.worker_id, job_id)

    async def _finish_no_retry(self, job_id, lease_version: int, err: str) -> None:
        async with session_scope() as session:
            await mark_failed_no_retry(session, job_id, lease_version, error_message=err)

    async def _finish_dead(self, job_id, lease_version: int, err: str) -> None:
        async with session_scope() as session:
            await mark_dead(session, job_id, lease_version, error_message=err)
        log.error("worker=%s DLQ job=%s err=%s", self.worker_id, job_id, err)

    async def _finish_retry_or_dead(self, claimed, *, error_message: str) -> None:
        spec = get_handler(claimed.handler_name)
        if claimed.attempts >= claimed.max_attempts:
            await self._finish_dead(claimed.id, claimed.lease_version, error_message)
            return
        delay = compute_delay(spec.retry_strategy, claimed.attempts)
        async with session_scope() as session:
            await mark_retry(
                session,
                claimed.id,
                claimed.lease_version,
                delay_seconds=delay,
                error_message=error_message,
            )
        log.info(
            "worker=%s retry job=%s in %.2fs (attempt %s/%s) err=%s",
            self.worker_id,
            claimed.id,
            delay,
            claimed.attempts,
            claimed.max_attempts,
            error_message,
        )


async def run_worker(queues: list[str] | None = None, use_listen_notify: bool = True) -> None:
    w = Worker(queues=queues, use_listen_notify=use_listen_notify)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, w.request_stop)
        except NotImplementedError:
            # Windows lacks add_signal_handler for SIGTERM; use signal.signal.
            signal.signal(sig, w.request_stop)

    await w.run()
