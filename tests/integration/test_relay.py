import asyncio
from uuid import UUID

import pytest
from aio_pika.abc import AbstractRobustQueue
from faststream.rabbit import RabbitBroker

from payments.adapters.broker.publisher import RabbitEventPublisher
from payments.domain.errors import EventPublishError
from payments.domain.models import PaymentCreated
from payments.domain.outbox import OutboxRelay
from payments.domain.ports import UnitOfWorkFactory
from tests.factories import build_outbox_event, build_payment
from tests.integration.messaging import drain_event_ids
from tests.integration.storage import store


async def store_events(unit_of_work_factory: UnitOfWorkFactory, count: int) -> list[UUID]:
    payment = build_payment()
    events = [build_outbox_event(payment_id=payment.id) for _ in range(count)]
    await store(unit_of_work_factory=unit_of_work_factory, payment=payment, events=events)

    return [event.id for event in events]


async def test_event_reaches_payments_new_queue(
    unit_of_work_factory: UnitOfWorkFactory,
    broker: RabbitBroker,
    payments_queue: AbstractRobustQueue,
) -> None:
    event_ids = await store_events(unit_of_work_factory=unit_of_work_factory, count=1)
    relay = OutboxRelay(
        unit_of_work_factory=unit_of_work_factory,
        publisher=RabbitEventPublisher(broker=broker),
        batch_size=100,
    )

    await relay.publish_batch()

    assert await drain_event_ids(queue=payments_queue) == event_ids


async def test_unroutable_message_raises_publish_error(broker: RabbitBroker) -> None:
    publisher = RabbitEventPublisher(broker=broker, routing_key="payments.unknown")
    event = PaymentCreated(event_id=UUID(int=1), payment_id=UUID(int=2), attempt=1)

    with pytest.raises(EventPublishError):
        await publisher.publish(message=event)


async def test_two_relays_publish_each_event_once(
    unit_of_work_factory: UnitOfWorkFactory,
    broker: RabbitBroker,
    payments_queue: AbstractRobustQueue,
) -> None:
    event_ids = await store_events(unit_of_work_factory=unit_of_work_factory, count=20)
    relays = [
        OutboxRelay(
            unit_of_work_factory=unit_of_work_factory,
            publisher=RabbitEventPublisher(broker=broker),
            batch_size=5,
        )
        for _ in range(2)
    ]

    while sum(await asyncio.gather(*(relay.publish_batch() for relay in relays))):
        pass

    assert sorted(await drain_event_ids(queue=payments_queue)) == sorted(event_ids)
