import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.models.job import Job, JobState


async def enqueue(
    session: AsyncSession,
    handler_name: str,
    payload: dict | None = None,
    *,
    run_at: datetime | None = None,
    delay_seconds: float | None = None,
    max_attempts: int | None = None,
    queue: str = "default",
    priority: int = 0,
    job_id: uuid.UUID | None = None,
) -> uuid.UUID:
    """Insert a job row. Returns the new job id.

    If `job_id` is supplied the caller is using a client-chosen idempotency
    token. Duplicate inserts on the same id will raise an IntegrityError and
    the caller may treat that as "already enqueued".
    """
    now = datetime.now(timezone.utc)
    scheduled_for: datetime | None = None
    effective_run_at = now

    if run_at is not None:
        effective_run_at = run_at
        scheduled_for = run_at
    elif delay_seconds is not None:
        effective_run_at = now + timedelta(seconds=delay_seconds)
        scheduled_for = effective_run_at

    job = Job(
        id=job_id or uuid.uuid4(),
        handler_name=handler_name,
        payload=payload or {},
        state=JobState.pending,
        attempts=0,
        max_attempts=max_attempts if max_attempts is not None else settings.max_attempts_default,
        run_at=effective_run_at,
        scheduled_for=scheduled_for,
        priority=priority,
        queue_name=queue,
    )
    session.add(job)
    await session.flush()
    return job.id
