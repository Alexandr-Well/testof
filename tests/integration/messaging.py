import asyncio
import json
from collections.abc import Callable
from uuid import UUID

from aio_pika.abc import AbstractIncomingMessage, AbstractRobustQueue

WAIT_TIMEOUT_SECONDS = 30.0
WAIT_STEP_SECONDS = 0.1


async def drain_event_ids(queue: AbstractRobustQueue) -> list[UUID]:
    event_ids = []
    while message := await queue.get(no_ack=True, fail=False, timeout=5):
        event_ids.append(UUID(json.loads(message.body)["event_id"]))

    return event_ids


async def wait_until(condition: Callable[[], bool], timeout: float = WAIT_TIMEOUT_SECONDS) -> None:
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(WAIT_STEP_SECONDS)


async def wait_for_message(
    queue: AbstractRobustQueue, timeout: float = WAIT_TIMEOUT_SECONDS
) -> AbstractIncomingMessage:
    async with asyncio.timeout(timeout):
        while not (message := await queue.get(no_ack=True, fail=False, timeout=5)):
            await asyncio.sleep(WAIT_STEP_SECONDS)

    return message
