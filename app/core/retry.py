import asyncio
from collections.abc import Awaitable, Callable
from typing import TypeVar

from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt, wait_exponential

T = TypeVar("T")


async def run_with_retry(
    action_name: str,
    operation: Callable[[], Awaitable[T]],
    timeout_seconds: int,
    attempts: int = 3,
) -> T:
    async for attempt in AsyncRetrying(
        stop=stop_after_attempt(attempts),
        wait=wait_exponential(multiplier=1, min=1, max=5),
        retry=retry_if_exception_type(Exception),
        reraise=True,
    ):
        with attempt:
            return await asyncio.wait_for(operation(), timeout=timeout_seconds)

    raise RuntimeError(f"Retry flow ended unexpectedly for action: {action_name}")
