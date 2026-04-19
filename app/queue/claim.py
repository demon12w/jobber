import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass
class ClaimedJob:
    id: uuid.UUID
    handler_name: str
    payload: dict
    attempts: int
    max_attempts: int
    priority: int
    queue_name: str
    leased_until: datetime
    leased_by: str
    lease_version: int


# The canonical "atomic claim" — one SQL statement. See docs/05_skip_locked.md.
#
# The UPDATE picks the top candidate via an inner SELECT that locks it with
# FOR UPDATE SKIP LOCKED, then updates state/lease/attempts in one shot. If
# the candidate is locked by another worker, SKIP LOCKED makes us silently
# move on to the next row instead of blocking.
_CLAIM_SQL = text(
    """
    UPDATE jobs
    SET state = 'running',
        attempts = attempts + 1,
        leased_until = now() + (:lease_seconds || ' seconds')::interval,
        leased_by = :worker_id,
        lease_version = lease_version + 1,
        updated_at = now()
    WHERE id = (
        SELECT id FROM jobs
        WHERE state = 'pending'
          AND run_at <= now()
          AND queue_name = ANY(:queues)
        ORDER BY priority DESC, run_at ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1
    )
    RETURNING id, handler_name, payload, attempts, max_attempts,
              priority, queue_name, leased_until, leased_by, lease_version;
    """
)


async def claim_one(
    session: AsyncSession,
    *,
    worker_id: str,
    queues: list[str],
    lease_seconds: int,
) -> ClaimedJob | None:
    result = await session.execute(
        _CLAIM_SQL,
        {"worker_id": worker_id, "queues": queues, "lease_seconds": lease_seconds},
    )
    row = result.mappings().first()
    if row is None:
        return None
    return ClaimedJob(
        id=row["id"],
        handler_name=row["handler_name"],
        payload=row["payload"] or {},
        attempts=row["attempts"],
        max_attempts=row["max_attempts"],
        priority=row["priority"],
        queue_name=row["queue_name"],
        leased_until=row["leased_until"],
        leased_by=row["leased_by"],
        lease_version=row["lease_version"],
    )


# Finish updates — each guarded by a compare-and-swap on lease_version so a
# worker whose lease was stolen by the reaper cannot overwrite the new claim.

_SUCCEED_SQL = text(
    """
    UPDATE jobs
    SET state = 'succeeded', leased_until = NULL, leased_by = NULL, updated_at = now()
    WHERE id = :id AND lease_version = :lease_version AND state = 'running'
    RETURNING id;
    """
)

_RETRY_SQL = text(
    """
    UPDATE jobs
    SET state = 'pending',
        leased_until = NULL,
        leased_by = NULL,
        run_at = :run_at,
        last_error = :err,
        updated_at = now()
    WHERE id = :id AND lease_version = :lease_version AND state = 'running'
    RETURNING id;
    """
)

_DEAD_SQL = text(
    """
    UPDATE jobs
    SET state = 'dead',
        leased_until = NULL,
        leased_by = NULL,
        last_error = :err,
        updated_at = now()
    WHERE id = :id AND lease_version = :lease_version AND state = 'running'
    RETURNING id;
    """
)

_FAILED_NO_RETRY_SQL = text(
    """
    UPDATE jobs
    SET state = 'failed',
        leased_until = NULL,
        leased_by = NULL,
        last_error = :err,
        updated_at = now()
    WHERE id = :id AND lease_version = :lease_version AND state = 'running'
    RETURNING id;
    """
)

_RENEW_SQL = text(
    """
    UPDATE jobs
    SET leased_until = now() + (:lease_seconds || ' seconds')::interval,
        updated_at = now()
    WHERE id = :id AND lease_version = :lease_version AND state = 'running'
    RETURNING leased_until;
    """
)


async def mark_succeeded(session: AsyncSession, job_id: uuid.UUID, lease_version: int) -> bool:
    result = await session.execute(_SUCCEED_SQL, {"id": job_id, "lease_version": lease_version})
    return result.first() is not None


async def mark_retry(
    session: AsyncSession,
    job_id: uuid.UUID,
    lease_version: int,
    *,
    delay_seconds: float,
    error_message: str,
) -> bool:
    run_at = datetime.now(timezone.utc) + timedelta(seconds=delay_seconds)
    result = await session.execute(
        _RETRY_SQL,
        {"id": job_id, "lease_version": lease_version, "run_at": run_at, "err": error_message},
    )
    return result.first() is not None


async def mark_dead(
    session: AsyncSession, job_id: uuid.UUID, lease_version: int, *, error_message: str
) -> bool:
    result = await session.execute(
        _DEAD_SQL, {"id": job_id, "lease_version": lease_version, "err": error_message}
    )
    return result.first() is not None


async def mark_failed_no_retry(
    session: AsyncSession, job_id: uuid.UUID, lease_version: int, *, error_message: str
) -> bool:
    result = await session.execute(
        _FAILED_NO_RETRY_SQL,
        {"id": job_id, "lease_version": lease_version, "err": error_message},
    )
    return result.first() is not None


async def renew_lease(
    session: AsyncSession,
    job_id: uuid.UUID,
    lease_version: int,
    *,
    lease_seconds: int,
) -> datetime | None:
    result = await session.execute(
        _RENEW_SQL,
        {"id": job_id, "lease_version": lease_version, "lease_seconds": lease_seconds},
    )
    row = result.first()
    return row[0] if row else None
