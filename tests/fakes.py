from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Self
from uuid import UUID

from payments.domain.errors import EventPublishError, WebhookDeliveryError
from payments.domain.models import OutboxEvent, OutboxStatus, Payment, PaymentCreated, PaymentStatus


class InMemoryStorage:
    def __init__(self) -> None:
        self.payments: dict[UUID, Payment] = {}
        self.events: dict[UUID, OutboxEvent] = {}


class FakePaymentRepository:
    def __init__(self, storage: InMemoryStorage) -> None:
        self._storage = storage

    async def add_if_absent(self, payment: Payment) -> bool:
        is_key_taken = any(
            stored.idempotency_key == payment.idempotency_key
            for stored in self._storage.payments.values()
        )
        if is_key_taken:
            return False
        self._storage.payments[payment.id] = replace(payment)

        return True

    async def get(self, payment_id: UUID) -> Payment | None:
        payment = self._storage.payments.get(payment_id)

        return replace(payment) if payment else None

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        return next(
            (
                replace(payment)
                for payment in self._storage.payments.values()
                if payment.idempotency_key == idempotency_key
            ),
            None,
        )

    async def complete_if_pending(self, payment_id: UUID, status: PaymentStatus) -> None:
        payment = self._storage.payments[payment_id]
        if payment.status is PaymentStatus.PENDING:
            payment.status = status
            payment.processed_at = datetime.now(tz=UTC)

    async def mark_webhook_delivered(self, payment_id: UUID) -> None:
        payment = self._storage.payments[payment_id]
        payment.webhook_delivered_at = payment.webhook_delivered_at or datetime.now(tz=UTC)


class FakeOutboxRepository:
    def __init__(self, storage: InMemoryStorage) -> None:
        self._storage = storage

    async def add(self, event: OutboxEvent) -> None:
        self._storage.events[event.id] = replace(event)

    async def get(self, event_id: UUID) -> OutboxEvent | None:
        event = self._storage.events.get(event_id)

        return replace(event) if event else None

    async def lock_ready(self, limit: int) -> list[OutboxEvent]:
        now = datetime.now(tz=UTC)
        ready_events = sorted(
            (
                event
                for event in self._storage.events.values()
                if event.status is OutboxStatus.PENDING and event.next_attempt_at <= now
            ),
            key=lambda event: event.next_attempt_at,
        )

        return [replace(event) for event in ready_events[:limit]]

    async def mark_published(self, event_id: UUID) -> None:
        event = self._storage.events[event_id]
        event.status = OutboxStatus.PUBLISHED
        event.published_at = datetime.now(tz=UTC)

    async def schedule_publish_retry(self, event_id: UUID, delay: timedelta) -> None:
        event = self._storage.events[event_id]
        event.publish_attempts += 1
        event.next_attempt_at = datetime.now(tz=UTC) + delay

    async def mark_processed(self, event_id: UUID) -> None:
        self._storage.events[event_id].status = OutboxStatus.PROCESSED

    async def register_failure(
        self, event_id: UUID, attempt: int, retry_delay: timedelta | None
    ) -> bool:
        event = self._storage.events[event_id]
        is_active = event.status in (OutboxStatus.PENDING, OutboxStatus.PUBLISHED)
        if event.processing_attempts != attempt - 1 or not is_active:
            return False
        event.processing_attempts = attempt
        if retry_delay is None:
            event.status = OutboxStatus.DEAD
        else:
            event.status = OutboxStatus.PENDING
            event.next_attempt_at = datetime.now(tz=UTC) + retry_delay

        return True


class FakeUnitOfWork:
    def __init__(self, storage: InMemoryStorage) -> None:
        self._storage = storage
        self.payments = FakePaymentRepository(storage=storage)
        self.outbox = FakeOutboxRepository(storage=storage)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        return None

    async def commit(self) -> None:
        return None


class FakeEventPublisher:
    def __init__(self, failing_event_ids: set[UUID] | None = None) -> None:
        self.failing_event_ids = failing_event_ids or set()
        self.published: list[PaymentCreated] = []

    async def publish(self, message: PaymentCreated) -> None:
        if message.event_id in self.failing_event_ids:
            raise EventPublishError(f"Broker rejected event {message.event_id}")
        self.published.append(message)


class FakePaymentGateway:
    def __init__(self, result: PaymentStatus = PaymentStatus.SUCCEEDED) -> None:
        self.result = result
        self.charged_payment_ids: list[UUID] = []

    async def charge(self, payment: Payment) -> PaymentStatus:
        self.charged_payment_ids.append(payment.id)

        return self.result


class FakeWebhookSender:
    def __init__(self, failures_before_success: int = 0) -> None:
        self.failures_left = failures_before_success
        self.sent: list[Payment] = []
        self.attempt_count = 0

    async def send(self, payment: Payment) -> None:
        self.attempt_count += 1
        if self.failures_left:
            self.failures_left -= 1
            raise WebhookDeliveryError(f"Webhook for payment {payment.id} failed")
        self.sent.append(payment)
