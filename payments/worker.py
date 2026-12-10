"""Consumer process: one handler of the payments.new queue does all the processing."""

import asyncio
import logging
import random

import httpx
from faststream import AckPolicy, FastStream, StreamMessage
from faststream.rabbit import RabbitBroker
from faststream.rabbit.annotations import RabbitMessage
from pydantic import ValidationError

from payments.adapters.broker.connection import create_broker
from payments.adapters.broker.messages import PaymentCreatedMessage
from payments.adapters.broker.topology import (
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_QUEUE,
    declare_topology,
)
from payments.adapters.gateway.emulator import EmulatedPaymentGateway
from payments.adapters.unit_of_work import SqlAlchemyUnitOfWork
from payments.adapters.webhook.client import HttpWebhookSender
from payments.database import create_engine, create_session_factory
from payments.domain.processing import PaymentProcessor, ProcessingOutcome
from payments.settings import get_broker_settings, get_database_settings, get_worker_settings

logger = logging.getLogger(__name__)


async def decode_raw_body(message: StreamMessage) -> bytes:
    """
    Keeps the body undecoded so that malformed messages reach the handler.

    Args:
        message (StreamMessage): Incoming message.

    Returns:
        bytes: Raw message body.
    """
    return message.body


async def handle_message(
    message: RabbitMessage, processor: PaymentProcessor, redelivery_pause_seconds: float
) -> None:
    """
    Processes one payments.new message and settles it manually.

    Malformed messages and rejected outcomes go to the dead letter queue. If processing
    raised, the failure could not be stored, so the message is requeued after a pause;
    the queue delivery limit dead-letters it when the outage lasts too long.

    Args:
        message (RabbitMessage): Incoming message.
        processor (PaymentProcessor): Payment processor.
        redelivery_pause_seconds (float): Pause before requeueing after an error.
    """
    try:
        payload = PaymentCreatedMessage.model_validate_json(message.body)
    except ValidationError:
        logger.warning("Malformed message sent to DLQ", extra={"message_id": message.message_id})
        await message.reject(requeue=False)
        return

    try:
        outcome = await processor.process(message=payload.to_event())
    except Exception:  # pylint: disable=broad-exception-caught
        logger.exception(
            "Processing crashed, message will be redelivered",
            extra={"event_id": str(payload.event_id)},
        )
        await asyncio.sleep(delay=redelivery_pause_seconds)
        await message.reject(requeue=True)
        return

    if outcome is ProcessingOutcome.REJECT:
        await message.reject(requeue=False)
        return

    await message.ack()


def register_payment_handler(
    broker: RabbitBroker, processor: PaymentProcessor, redelivery_pause_seconds: float
) -> None:
    """
    Subscribes the payment handler to the payments.new queue with manual acknowledgement.

    Args:
        broker (RabbitBroker): Not yet started broker.
        processor (PaymentProcessor): Payment processor.
        redelivery_pause_seconds (float): Pause before requeueing after an error.
    """

    @broker.subscriber(
        queue=PAYMENTS_NEW_QUEUE,
        exchange=PAYMENTS_EXCHANGE,
        ack_policy=AckPolicy.MANUAL,
        decoder=decode_raw_body,
    )
    async def on_message(message: RabbitMessage) -> None:
        await handle_message(
            message=message,
            processor=processor,
            redelivery_pause_seconds=redelivery_pause_seconds,
        )


def create_app() -> FastStream:
    """
    Builds the consumer application with its database pool and HTTP client.

    Returns:
        FastStream: Application ready to run.
    """
    settings = get_worker_settings()
    engine = create_engine(database_url=get_database_settings().database_url)
    session_factory = create_session_factory(engine=engine)
    http_client = httpx.AsyncClient()
    broker = create_broker(rabbitmq_url=get_broker_settings().rabbitmq_url)
    processor = PaymentProcessor(
        unit_of_work_factory=lambda: SqlAlchemyUnitOfWork(session_factory=session_factory),
        gateway=EmulatedPaymentGateway(
            random_generator=random.Random(),
            min_delay_seconds=settings.gateway_min_delay_seconds,
            max_delay_seconds=settings.gateway_max_delay_seconds,
            success_rate=settings.gateway_success_rate,
        ),
        webhook_sender=HttpWebhookSender(
            http_client=http_client, timeout_seconds=settings.webhook_timeout_seconds
        ),
    )
    register_payment_handler(
        broker=broker,
        processor=processor,
        redelivery_pause_seconds=settings.redelivery_pause_seconds,
    )

    async def declare_broker_topology() -> None:
        await broker.connect()
        await declare_topology(broker=broker)

    async def close_resources() -> None:
        await http_client.aclose()
        await engine.dispose()

    return FastStream(
        broker, on_startup=[declare_broker_topology], after_shutdown=[close_resources]
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(create_app().run())
