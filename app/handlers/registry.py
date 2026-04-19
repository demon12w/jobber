from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from app.queue.errors import HandlerNotRegistered


@dataclass
class HandlerContext:
    """Passed to each handler. Lets a handler renew its own lease."""

    job_id: uuid.UUID
    attempts: int
    renew_lease: Callable[[], Awaitable[None]] | None = None


HandlerFn = Callable[[dict[str, Any], HandlerContext], Awaitable[None]]


@dataclass
class HandlerSpec:
    name: str
    fn: HandlerFn
    retry_strategy: str = "exponential_full_jitter"
    lease_seconds: int | None = None
    options: dict[str, Any] = field(default_factory=dict)


HANDLERS: dict[str, HandlerSpec] = {}


def register(
    name: str,
    *,
    retry_strategy: str = "exponential_full_jitter",
    lease_seconds: int | None = None,
    **options: Any,
) -> Callable[[HandlerFn], HandlerFn]:
    def decorator(fn: HandlerFn) -> HandlerFn:
        HANDLERS[name] = HandlerSpec(
            name=name,
            fn=fn,
            retry_strategy=retry_strategy,
            lease_seconds=lease_seconds,
            options=options,
        )
        return fn

    return decorator


def get_handler(name: str) -> HandlerSpec:
    try:
        return HANDLERS[name]
    except KeyError as exc:
        raise HandlerNotRegistered(name) from exc
