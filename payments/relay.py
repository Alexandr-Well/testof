"""Outbox relay process: publishes due outbox events to RabbitMQ."""

import asyncio
import contextlib
import logging
import signal

from payments.adapters.broker.connection import create_broker
from payments.adapters.broker.publisher import RabbitEventPublisher
from payments.adapters.broker.topology import declare_topology
from payments.adapters.unit_of_work import SqlAlchemyUnitOfWork
from payments.database import create_engine, create_session_factory
from payments.domain.outbox import OutboxRelay
from payments.settings import get_broker_settings, get_database_settings, get_relay_settings

logger = logging.getLogger(__name__)


async def run_relay(stop_event: asyncio.Event) -> None:
    """
    Publishes outbox events in a loop until the stop event is set.

    A full batch is followed by the next one immediately; otherwise the loop waits for
    the poll interval.

    Args:
        stop_event (asyncio.Event): Event that ends the loop.
    """
    relay_settings = get_relay_settings()
    engine = create_engine(database_url=get_database_settings().database_url)
    session_factory = create_session_factory(engine=engine)
    broker = create_broker(rabbitmq_url=get_broker_settings().rabbitmq_url)
    await broker.start()
    await declare_topology(broker=broker)
    relay = OutboxRelay(
        unit_of_work_factory=lambda: SqlAlchemyUnitOfWork(session_factory=session_factory),
        publisher=RabbitEventPublisher(broker=broker),
        batch_size=relay_settings.relay_batch_size,
    )
    logger.info("Outbox relay started")

    try:
        while not stop_event.is_set():
            has_more_events = await try_publish_batch(relay=relay)
            if has_more_events:
                continue

            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    stop_event.wait(), timeout=relay_settings.relay_poll_interval_seconds
                )
    finally:
        await broker.stop()
        await engine.dispose()
        logger.info("Outbox relay stopped")


async def try_publish_batch(relay: OutboxRelay) -> bool:
    """
    Publishes one batch; an error is logged and does not stop the relay loop.

    Args:
        relay (OutboxRelay): Outbox relay.

    Returns:
        bool: True if the batch was full and more events are probably due.
    """
    try:
        published_count = await relay.publish_batch()
    except Exception:  # pylint: disable=broad-exception-caught
        logger.exception("Outbox relay iteration failed")
        return False

    return published_count == relay.batch_size


async def main() -> None:
    """Runs the relay until SIGINT or SIGTERM."""
    logging.basicConfig(level=logging.INFO)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for stop_signal in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(stop_signal, stop_event.set)

    await run_relay(stop_event=stop_event)


if __name__ == "__main__":
    asyncio.run(main())
