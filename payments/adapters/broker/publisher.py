"""Publication of payment events to RabbitMQ."""

from faststream.rabbit import RabbitBroker

from payments.adapters.broker.messages import PaymentCreatedMessage
from payments.adapters.broker.topology import PAYMENTS_EXCHANGE, PAYMENTS_NEW_ROUTING_KEY
from payments.domain.errors import EventPublishError
from payments.domain.models import PaymentCreated

PUBLISH_TIMEOUT_SECONDS = 5.0
JSON_CONTENT_TYPE = "application/json"


class RabbitEventPublisher:
    """Publishes persistent, broker-confirmed payment events."""

    def __init__(self, broker: RabbitBroker, routing_key: str = PAYMENTS_NEW_ROUTING_KEY) -> None:
        self._broker = broker
        self._routing_key = routing_key

    async def publish(self, message: PaymentCreated) -> None:
        """
        Publishes the message and waits for the broker confirmation.

        Args:
            message (PaymentCreated): Message to publish.

        Raises:
            EventPublishError: If the broker is unavailable, times out or cannot route
                the message.
        """
        body = PaymentCreatedMessage.from_event(event=message)

        try:
            await self._broker.publish(
                message=body.model_dump_json().encode(),
                exchange=PAYMENTS_EXCHANGE,
                routing_key=self._routing_key,
                mandatory=True,
                persist=True,
                timeout=PUBLISH_TIMEOUT_SECONDS,
                message_id=str(message.event_id),
                content_type=JSON_CONTENT_TYPE,
            )
        except Exception as error:
            raise EventPublishError(f"Failed to publish event {message.event_id}") from error
