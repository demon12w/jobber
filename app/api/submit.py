from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session
from app.handlers import registry as _handlers  # noqa: F401 — ensure handlers registered
from app.models.job import Job, JobState
from app.queue.enqueue import enqueue
from app.queue.notify import notify_new_job

app = FastAPI(title="NARRATE Queue Lab")


class EnqueueRequest(BaseModel):
    handler: str
    payload: dict[str, Any] = Field(default_factory=dict)
    queue: str = "default"
    priority: int = 0
    max_attempts: int | None = None
    run_at: datetime | None = None
    delay_seconds: float | None = None


class EnqueueResponse(BaseModel):
    id: uuid.UUID


class JobView(BaseModel):
    id: uuid.UUID
    handler_name: str
    payload: dict
    state: JobState
    attempts: int
    max_attempts: int
    priority: int
    queue_name: str
    run_at: datetime
    leased_until: datetime | None
    leased_by: str | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


@app.post("/jobs", response_model=EnqueueResponse, status_code=201)
async def submit_job(
    req: EnqueueRequest, session: AsyncSession = Depends(get_session)
) -> EnqueueResponse:
    job_id = await enqueue(
        session,
        req.handler,
        req.payload,
        run_at=req.run_at,
        delay_seconds=req.delay_seconds,
        max_attempts=req.max_attempts,
        queue=req.queue,
        priority=req.priority,
    )
    await notify_new_job(session, req.queue)
    return EnqueueResponse(id=job_id)


@app.get("/jobs/{job_id}", response_model=JobView)
async def get_job(job_id: uuid.UUID, session: AsyncSession = Depends(get_session)) -> JobView:
    job = await session.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "not found")
    return JobView.model_validate(job)


@app.get("/jobs/dead/list", response_model=list[JobView])
async def list_dead(session: AsyncSession = Depends(get_session)) -> list[JobView]:
    result = await session.execute(
        select(Job).where(Job.state == JobState.dead).order_by(Job.updated_at.desc()).limit(200)
    )
    return [JobView.model_validate(j) for j in result.scalars()]


@app.post("/jobs/{job_id}/revive", response_model=JobView)
async def revive(job_id: uuid.UUID, session: AsyncSession = Depends(get_session)) -> JobView:
    job = await session.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "not found")
    if job.state != JobState.dead:
        raise HTTPException(400, f"job is in state {job.state}, not dead")
    job.state = JobState.pending
    job.attempts = 0
    job.last_error = None
    job.leased_until = None
    job.leased_by = None
    await session.flush()
    await notify_new_job(session, job.queue_name)
    return JobView.model_validate(job)


@app.get("/stats")
async def stats(session: AsyncSession = Depends(get_session)) -> dict:
    result = await session.execute(
        select(Job.state, func.count().label("n")).group_by(Job.state)
    )
    by_state = {row.state.value: row.n for row in result}
    running = await session.execute(
        text(
            "SELECT count(*) FROM jobs "
            "WHERE state='running' AND leased_until < now()"
        )
    )
    by_state["running_lease_expired"] = running.scalar_one()
    return by_state
