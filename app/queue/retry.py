import math
import random
from collections.abc import Callable

from app.config import settings

RetryStrategy = Callable[..., float]


def fixed(attempts: int, base: float = 5.0, cap: float = math.inf) -> float:
    return min(cap, base)


def exponential(attempts: int, base: float = 2.0, cap: float = 3600.0) -> float:
    # attempts starts at 1 on the first failure
    return min(cap, base ** attempts)


def exponential_full_jitter(attempts: int, base: float = 2.0, cap: float = 3600.0) -> float:
    top = min(cap, base ** attempts)
    return random.uniform(0, top)


def exponential_equal_jitter(attempts: int, base: float = 2.0, cap: float = 3600.0) -> float:
    top = min(cap, base ** attempts)
    return (top / 2) + random.uniform(0, top / 2)


def exponential_decorrelated_jitter(
    attempts: int,
    base: float = 2.0,
    cap: float = 3600.0,
    last_wait: float = 0.0,
) -> float:
    """Decorrelated jitter from AWS Architecture Blog.

    sleep = min(cap, random.uniform(base, last_wait * 3))
    """
    floor = base
    ceiling = max(base, last_wait * 3)
    return min(cap, random.uniform(floor, ceiling))


STRATEGIES: dict[str, RetryStrategy] = {
    "fixed": fixed,
    "exponential": exponential,
    "exponential_full_jitter": exponential_full_jitter,
    "exponential_equal_jitter": exponential_equal_jitter,
    "exponential_decorrelated_jitter": exponential_decorrelated_jitter,
}


def compute_delay(strategy_name: str, attempts: int, last_wait: float = 0.0) -> float:
    fn = STRATEGIES.get(strategy_name, exponential_full_jitter)
    kwargs = dict(
        attempts=attempts,
        base=settings.backoff_base_seconds,
        cap=settings.backoff_cap_seconds,
    )
    if strategy_name == "exponential_decorrelated_jitter":
        kwargs["last_wait"] = last_wait
    return fn(**kwargs)
