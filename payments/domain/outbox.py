"""Publication of outbox events."""

import logging

from payments.domain.errors import EventPublishError
from payments.domain.models import OutboxEvent, PaymentCreated
from payments.domain.ports import EventPublisher, UnitOfWorkFactory
from payments.domain.retry import get_publish_retry_delay

logger = logging.getLogger(__name__)


class OutboxRelay:
    """Moves due outbox events to the message broker."""

    def __init__(
        self,
        unit_of_work_factory: UnitOfWorkFactory,
        publisher: EventPublisher,
        batch_size: int,
    ) -> None:
        self._unit_of_work_factory = unit_of_work_factory
        self._publisher = publisher
        self.batch_size = batch_size

    async def publish_batch(self) -> int:
        """
        Publishes one batch of due events.

        Events stay locked until the batch is committed. The first failed publication
        postpones that event and ends the batch, because the broker is most likely down;
        events published before it remain marked as published.

        Returns:
            int: Number of events published.
        """
        published_count = 0

        async with self._unit_of_work_factory() as unit_of_work:
            events = await unit_of_work.outbox.lock_ready(limit=self.batch_size)
            for event in events:
                try:
                    await self._publisher.publish(message=build_message(event=event))
                except EventPublishError:
                    retry_delay = get_publish_retry_delay(
                        failed_attempts=event.publish_attempts + 1
                    )
                    logger.exception(
                        "Event publication failed, retry in %s",
                        retry_delay,
                        extra={"event_id": str(event.id)},
                    )
                    await unit_of_work.outbox.schedule_publish_retry(
                        event_id=event.id, delay=retry_delay
                    )
                    break

                await unit_of_work.outbox.mark_published(event_id=event.id)
                published_count += 1

            await unit_of_work.commit()

        return published_count


def build_message(event: OutboxEvent) -> PaymentCreated:
    """
    Builds the broker message for the next processing attempt of the event.

    Args:
        event (OutboxEvent): Outbox event.

    Returns:
        PaymentCreated: Message carrying the attempt number the consumer will check.
    """
    return PaymentCreated(
        event_id=event.id,
        payment_id=event.payment_id,
        attempt=event.processing_attempts + 1,
    )
