import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from decimal import Decimal
from uuid import uuid4

import pytest
from aio_pika.abc import AbstractRobustQueue
from faststream.rabbit import RabbitBroker

from payments.adapters.broker.connection import create_broker
from payments.adapters.broker.publisher import RabbitEventPublisher
from payments.adapters.broker.topology import PAYMENTS_EXCHANGE, PAYMENTS_NEW_ROUTING_KEY
from payments.domain.models import Currency, Payment, PaymentCreated, PaymentDraft, PaymentStatus
from payments.domain.outbox import OutboxRelay
from payments.domain.payments import PaymentService
from payments.domain.ports import UnitOfWorkFactory
from payments.domain.processing import PaymentProcessor, ProcessingOutcome
from payments.settings import get_broker_settings
from payments.worker import register_payment_handler
from tests.fakes import FakePaymentGateway, FakeWebhookSender
from tests.integration.messaging import wait_for_message, wait_until

ALWAYS_FAILING = 100
VALID_MESSAGE_BODY = (
    b'{"event_id": "00000000-0000-0000-0000-000000000001",'
    b' "payment_id": "00000000-0000-0000-0000-000000000002", "attempt": 1}'
)

ConsumerStarter = Callable[..., Awaitable[RabbitBroker]]


class CrashingProcessor:
    def __init__(self) -> None:
        self.call_count = 0

    async def process(self, message: PaymentCreated) -> ProcessingOutcome:
        self.call_count += 1
        raise ConnectionError(f"Database is unavailable for event {message.event_id}")


class HangingProcessor:
    def __init__(self) -> None:
        self.started = asyncio.Event()

    async def process(self, message: PaymentCreated) -> ProcessingOutcome:
        self.started.set()
        await asyncio.Event().wait()

        return ProcessingOutcome.ACK


@pytest.fixture
async def start_consumer(payments_queue: AbstractRobustQueue) -> AsyncIterator[ConsumerStarter]:
    started_brokers: list[RabbitBroker] = []

    async def start(processor: object, graceful_timeout_seconds: float = 1.0) -> RabbitBroker:
        consumer_broker = create_broker(
            rabbitmq_url=get_broker_settings().rabbitmq_url,
            graceful_timeout_seconds=graceful_timeout_seconds,
        )
        register_payment_handler(
            broker=consumer_broker, processor=processor, redelivery_pause_seconds=0.0
        )
        await consumer_broker.start()
        started_brokers.append(consumer_broker)

        return consumer_broker

    yield start

    for consumer_broker in started_brokers:
        await consumer_broker.stop()


@pytest.fixture
async def running_relay(
    unit_of_work_factory: UnitOfWorkFactory, broker: RabbitBroker
) -> AsyncIterator[None]:
    relay = OutboxRelay(
        unit_of_work_factory=unit_of_work_factory,
        publisher=RabbitEventPublisher(broker=broker),
        batch_size=100,
    )

    async def publish_forever() -> None:
        while True:
            await relay.publish_batch()
            await asyncio.sleep(0.1)

    relay_task = asyncio.create_task(publish_forever())

    yield

    relay_task.cancel()


def build_processor(
    unit_of_work_factory: UnitOfWorkFactory, webhook_sender: FakeWebhookSender
) -> PaymentProcessor:
    return PaymentProcessor(
        unit_of_work_factory=unit_of_work_factory,
        gateway=FakePaymentGateway(),
        webhook_sender=webhook_sender,
    )


async def create_payment(unit_of_work_factory: UnitOfWorkFactory) -> Payment:
    draft = PaymentDraft(
        amount=Decimal("100.00"),
        currency=Currency.RUB,
        description="Order 42",
        metadata={},
        webhook_url="http://webhook-receiver:8080/ok",
    )

    return await PaymentService(unit_of_work_factory=unit_of_work_factory).create(
        draft=draft, idempotency_key=str(uuid4())
    )


async def publish_raw(broker: RabbitBroker, body: bytes) -> None:
    await broker.publish(
        message=body,
        exchange=PAYMENTS_EXCHANGE,
        routing_key=PAYMENTS_NEW_ROUTING_KEY,
        persist=True,
    )


@pytest.mark.usefixtures("running_relay")
async def test_payment_goes_from_api_to_webhook(
    unit_of_work_factory: UnitOfWorkFactory, start_consumer: ConsumerStarter
) -> None:
    webhook_sender = FakeWebhookSender()
    await start_consumer(
        processor=build_processor(
            unit_of_work_factory=unit_of_work_factory, webhook_sender=webhook_sender
        )
    )

    payment = await create_payment(unit_of_work_factory=unit_of_work_factory)
    await wait_until(condition=lambda: webhook_sender.sent)

    assert [(sent.id, sent.status) for sent in webhook_sender.sent] == [
        (payment.id, PaymentStatus.SUCCEEDED)
    ]


@pytest.mark.usefixtures("running_relay")
async def test_message_is_in_dlq_after_exactly_three_webhook_calls(
    unit_of_work_factory: UnitOfWorkFactory,
    start_consumer: ConsumerStarter,
    dead_letter_queue: AbstractRobustQueue,
) -> None:
    webhook_sender = FakeWebhookSender(failures_before_success=ALWAYS_FAILING)
    await start_consumer(
        processor=build_processor(
            unit_of_work_factory=unit_of_work_factory, webhook_sender=webhook_sender
        )
    )

    await create_payment(unit_of_work_factory=unit_of_work_factory)
    await wait_for_message(queue=dead_letter_queue)

    assert webhook_sender.attempt_count == 3


@pytest.mark.parametrize(
    "body", [b"not json", b'{"payment_id": "00000000-0000-0000-0000-000000000002"}', b""]
)
async def test_malformed_message_goes_to_dlq(
    broker: RabbitBroker,
    start_consumer: ConsumerStarter,
    dead_letter_queue: AbstractRobustQueue,
    body: bytes,
) -> None:
    await start_consumer(processor=CrashingProcessor())

    await publish_raw(broker=broker, body=body)
    dead_letter = await wait_for_message(queue=dead_letter_queue)

    assert dead_letter.body == body


@pytest.mark.usefixtures("running_relay")
async def test_valid_message_is_processed_after_malformed_one(
    unit_of_work_factory: UnitOfWorkFactory,
    broker: RabbitBroker,
    start_consumer: ConsumerStarter,
) -> None:
    webhook_sender = FakeWebhookSender()
    await start_consumer(
        processor=build_processor(
            unit_of_work_factory=unit_of_work_factory, webhook_sender=webhook_sender
        )
    )
    await publish_raw(broker=broker, body=b"not json")

    payment = await create_payment(unit_of_work_factory=unit_of_work_factory)
    await wait_until(condition=lambda: webhook_sender.sent)

    assert webhook_sender.sent[0].id == payment.id


async def test_message_returns_to_queue_when_database_is_unavailable(
    broker: RabbitBroker, start_consumer: ConsumerStarter
) -> None:
    processor = CrashingProcessor()
    await start_consumer(processor=processor)

    await publish_raw(broker=broker, body=VALID_MESSAGE_BODY)
    await wait_until(condition=lambda: processor.call_count >= 2)

    assert processor.call_count >= 2


async def test_message_goes_to_dlq_after_delivery_limit_when_database_is_unavailable(
    broker: RabbitBroker,
    start_consumer: ConsumerStarter,
    dead_letter_queue: AbstractRobustQueue,
) -> None:
    await start_consumer(processor=CrashingProcessor())

    await publish_raw(broker=broker, body=VALID_MESSAGE_BODY)
    dead_letter = await wait_for_message(queue=dead_letter_queue)

    assert dead_letter.body == VALID_MESSAGE_BODY


async def test_message_is_redelivered_when_consumer_stops_midway(
    broker: RabbitBroker,
    start_consumer: ConsumerStarter,
    payments_queue: AbstractRobustQueue,
) -> None:
    processor = HangingProcessor()
    consumer_broker = await start_consumer(processor=processor)
    await publish_raw(broker=broker, body=VALID_MESSAGE_BODY)
    await asyncio.wait_for(processor.started.wait(), timeout=10)

    await consumer_broker.stop()
    redelivered = await wait_for_message(queue=payments_queue)

    assert redelivered.body == VALID_MESSAGE_BODY
