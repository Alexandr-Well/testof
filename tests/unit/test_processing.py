from datetime import UTC, datetime, timedelta

import pytest

from payments.domain.models import (
    OutboxEvent,
    OutboxStatus,
    Payment,
    PaymentCreated,
    PaymentStatus,
)
from payments.domain.processing import PaymentProcessor, ProcessingOutcome
from tests.factories import build_outbox_event, build_payment
from tests.fakes import (
    FakeOutboxRepository,
    FakePaymentGateway,
    FakeUnitOfWork,
    FakeWebhookSender,
    InMemoryStorage,
)

ALWAYS_FAILING = 100


@pytest.fixture
def storage() -> InMemoryStorage:
    return InMemoryStorage()


def add_published_event(
    storage: InMemoryStorage, processing_attempts: int = 0
) -> tuple[Payment, OutboxEvent]:
    payment = build_payment()
    event = build_outbox_event(
        payment_id=payment.id,
        status=OutboxStatus.PUBLISHED,
        processing_attempts=processing_attempts,
    )
    storage.payments[payment.id] = payment
    storage.events[event.id] = event

    return payment, event


def build_message(event: OutboxEvent, attempt: int | None = None) -> PaymentCreated:
    return PaymentCreated(
        event_id=event.id,
        payment_id=event.payment_id,
        attempt=attempt or event.processing_attempts + 1,
    )


def build_processor(
    storage: InMemoryStorage,
    gateway: FakePaymentGateway | None = None,
    webhook_sender: FakeWebhookSender | None = None,
) -> PaymentProcessor:
    return PaymentProcessor(
        unit_of_work_factory=lambda: FakeUnitOfWork(storage=storage),
        gateway=gateway or FakePaymentGateway(),
        webhook_sender=webhook_sender or FakeWebhookSender(),
    )


async def test_successful_payment_is_acked_and_event_processed(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage)

    outcome = await build_processor(storage=storage).process(message=build_message(event=event))

    assert (outcome, storage.events[event.id].status) == (
        ProcessingOutcome.ACK,
        OutboxStatus.PROCESSED,
    )


async def test_successful_payment_gets_processed_at(storage: InMemoryStorage) -> None:
    payment, event = add_published_event(storage=storage)

    await build_processor(storage=storage).process(message=build_message(event=event))

    assert storage.payments[payment.id].processed_at is not None


async def test_declined_payment_is_failed_and_acked(storage: InMemoryStorage) -> None:
    payment, event = add_published_event(storage=storage)
    gateway = FakePaymentGateway(result=PaymentStatus.FAILED)

    outcome = await build_processor(storage=storage, gateway=gateway).process(
        message=build_message(event=event)
    )

    assert (outcome, storage.payments[payment.id].status) == (
        ProcessingOutcome.ACK,
        PaymentStatus.FAILED,
    )


async def test_declined_payment_sends_webhook(storage: InMemoryStorage) -> None:
    payment, event = add_published_event(storage=storage)
    webhook_sender = FakeWebhookSender()
    processor = build_processor(
        storage=storage,
        gateway=FakePaymentGateway(result=PaymentStatus.FAILED),
        webhook_sender=webhook_sender,
    )

    await processor.process(message=build_message(event=event))

    assert [(sent.id, sent.status) for sent in webhook_sender.sent] == [
        (payment.id, PaymentStatus.FAILED)
    ]


async def test_retry_after_webhook_error_does_not_charge_again(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage)
    gateway = FakePaymentGateway()
    processor = build_processor(
        storage=storage,
        gateway=gateway,
        webhook_sender=FakeWebhookSender(failures_before_success=1),
    )
    await processor.process(message=build_message(event=event, attempt=1))

    await processor.process(message=build_message(event=event, attempt=2))

    assert len(gateway.charged_payment_ids) == 1


async def test_first_webhook_error_schedules_retry_in_two_seconds(
    storage: InMemoryStorage,
) -> None:
    _, event = add_published_event(storage=storage)
    processor = build_processor(
        storage=storage, webhook_sender=FakeWebhookSender(failures_before_success=1)
    )

    await processor.process(message=build_message(event=event))

    retry_in = storage.events[event.id].next_attempt_at - datetime.now(tz=UTC)
    assert timedelta(seconds=1) < retry_in <= timedelta(seconds=2)


async def test_first_webhook_error_returns_event_to_pending(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage)
    processor = build_processor(
        storage=storage, webhook_sender=FakeWebhookSender(failures_before_success=1)
    )

    outcome = await processor.process(message=build_message(event=event))

    assert (outcome, storage.events[event.id].status) == (
        ProcessingOutcome.ACK,
        OutboxStatus.PENDING,
    )


async def test_third_webhook_error_rejects_message(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage, processing_attempts=2)
    processor = build_processor(
        storage=storage, webhook_sender=FakeWebhookSender(failures_before_success=ALWAYS_FAILING)
    )

    outcome = await processor.process(message=build_message(event=event))

    assert outcome is ProcessingOutcome.REJECT


async def test_third_webhook_error_marks_event_dead(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage, processing_attempts=2)
    processor = build_processor(
        storage=storage, webhook_sender=FakeWebhookSender(failures_before_success=ALWAYS_FAILING)
    )

    await processor.process(message=build_message(event=event))

    assert storage.events[event.id].status is OutboxStatus.DEAD


async def test_stale_attempt_is_acked_without_processing(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage, processing_attempts=1)
    gateway = FakePaymentGateway()

    outcome = await build_processor(storage=storage, gateway=gateway).process(
        message=build_message(event=event, attempt=1)
    )

    assert (outcome, gateway.charged_payment_ids) == (ProcessingOutcome.ACK, [])


async def test_processed_event_is_acked_without_webhook(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage)
    storage.events[event.id].status = OutboxStatus.PROCESSED
    webhook_sender = FakeWebhookSender()

    outcome = await build_processor(storage=storage, webhook_sender=webhook_sender).process(
        message=build_message(event=event)
    )

    assert (outcome, webhook_sender.sent) == (ProcessingOutcome.ACK, [])


async def test_delivered_webhook_is_not_sent_again(storage: InMemoryStorage) -> None:
    payment, event = add_published_event(storage=storage)
    storage.payments[payment.id].status = PaymentStatus.SUCCEEDED
    storage.payments[payment.id].webhook_delivered_at = datetime.now(tz=UTC)
    webhook_sender = FakeWebhookSender()

    await build_processor(storage=storage, webhook_sender=webhook_sender).process(
        message=build_message(event=event)
    )

    assert not webhook_sender.sent


async def test_dead_event_is_rejected(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage)
    storage.events[event.id].status = OutboxStatus.DEAD

    outcome = await build_processor(storage=storage).process(message=build_message(event=event))

    assert outcome is ProcessingOutcome.REJECT


async def test_unknown_event_is_rejected(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage)
    del storage.events[event.id]

    outcome = await build_processor(storage=storage).process(message=build_message(event=event))

    assert outcome is ProcessingOutcome.REJECT


async def test_failure_registration_error_is_propagated(
    storage: InMemoryStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail_registration(*_: object, **__: object) -> bool:
        raise ConnectionError("Database is unavailable")

    monkeypatch.setattr(FakeOutboxRepository, "register_failure", fail_registration)
    _, event = add_published_event(storage=storage)
    processor = build_processor(
        storage=storage, webhook_sender=FakeWebhookSender(failures_before_success=1)
    )

    with pytest.raises(ConnectionError):
        await processor.process(message=build_message(event=event))


async def test_late_duplicate_of_dead_event_is_acked(storage: InMemoryStorage) -> None:
    _, event = add_published_event(storage=storage, processing_attempts=3)
    storage.events[event.id].status = OutboxStatus.DEAD

    outcome = await build_processor(storage=storage).process(
        message=build_message(event=event, attempt=3)
    )

    assert outcome is ProcessingOutcome.ACK
