from datetime import timedelta

import pytest

from payments.domain.models import OutboxEvent, OutboxStatus
from payments.domain.outbox import OutboxRelay
from tests.factories import build_outbox_event, build_payment
from tests.fakes import FakeEventPublisher, FakeUnitOfWork, InMemoryStorage


@pytest.fixture
def storage() -> InMemoryStorage:
    return InMemoryStorage()


def add_events(storage: InMemoryStorage, count: int) -> list[OutboxEvent]:
    payment = build_payment()
    storage.payments[payment.id] = payment
    events = [
        build_outbox_event(payment_id=payment.id, next_attempt_in=timedelta(seconds=-10 + index))
        for index in range(count)
    ]
    storage.events.update({event.id: event for event in events})

    return events


def build_relay(storage: InMemoryStorage, publisher: FakeEventPublisher) -> OutboxRelay:
    return OutboxRelay(
        unit_of_work_factory=lambda: FakeUnitOfWork(storage=storage),
        publisher=publisher,
        batch_size=100,
    )


async def test_publish_batch_marks_events_published(storage: InMemoryStorage) -> None:
    events = add_events(storage=storage, count=2)
    relay = build_relay(storage=storage, publisher=FakeEventPublisher())

    await relay.publish_batch()

    assert [storage.events[event.id].status for event in events] == [OutboxStatus.PUBLISHED] * 2


async def test_published_attempt_is_next_processing_attempt(storage: InMemoryStorage) -> None:
    (event,) = add_events(storage=storage, count=1)
    event.processing_attempts = 1
    publisher = FakeEventPublisher()

    await build_relay(storage=storage, publisher=publisher).publish_batch()

    assert publisher.published[0].attempt == 2


async def test_failed_publish_counts_publish_attempt(storage: InMemoryStorage) -> None:
    (event,) = add_events(storage=storage, count=1)
    publisher = FakeEventPublisher(failing_event_ids={event.id})

    await build_relay(storage=storage, publisher=publisher).publish_batch()

    assert storage.events[event.id].publish_attempts == 1


async def test_failed_publish_keeps_processing_attempts_unchanged(
    storage: InMemoryStorage,
) -> None:
    (event,) = add_events(storage=storage, count=1)
    publisher = FakeEventPublisher(failing_event_ids={event.id})

    await build_relay(storage=storage, publisher=publisher).publish_batch()

    assert storage.events[event.id].processing_attempts == 0


async def test_failed_publish_stops_batch(storage: InMemoryStorage) -> None:
    failing_event, _ = add_events(storage=storage, count=2)
    publisher = FakeEventPublisher(failing_event_ids={failing_event.id})

    await build_relay(storage=storage, publisher=publisher).publish_batch()

    assert not publisher.published


async def test_successful_events_before_failure_stay_published(storage: InMemoryStorage) -> None:
    successful_event, failing_event = add_events(storage=storage, count=2)
    publisher = FakeEventPublisher(failing_event_ids={failing_event.id})

    await build_relay(storage=storage, publisher=publisher).publish_batch()

    assert storage.events[successful_event.id].status is OutboxStatus.PUBLISHED


async def test_failed_publish_postpones_event(storage: InMemoryStorage) -> None:
    (event,) = add_events(storage=storage, count=1)
    publisher = FakeEventPublisher(failing_event_ids={event.id})
    relay = build_relay(storage=storage, publisher=publisher)
    await relay.publish_batch()
    publisher.failing_event_ids.clear()

    published_count = await relay.publish_batch()

    assert published_count == 0
