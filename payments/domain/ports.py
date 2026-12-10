"""Interfaces the domain needs from infrastructure."""

from collections.abc import Callable
from datetime import timedelta
from types import TracebackType
from typing import Protocol, Self
from uuid import UUID

from payments.domain.models import OutboxEvent, Payment, PaymentCreated, PaymentStatus


class PaymentRepository(Protocol):
    """Storage of payments."""

    async def add_if_absent(self, payment: Payment) -> bool:
        """Stores the payment unless its idempotency key is taken; returns whether it was added."""

    async def get(self, payment_id: UUID) -> Payment | None:
        """Returns the payment or None."""

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        """Returns the payment created with the key or None."""

    async def complete_if_pending(self, payment_id: UUID, status: PaymentStatus) -> None:
        """Sets a final status only for a pending payment."""

    async def mark_webhook_delivered(self, payment_id: UUID) -> None:
        """Records the first successful webhook delivery."""


class OutboxRepository(Protocol):
    """Storage of outbox events and their retry state."""

    async def add(self, event: OutboxEvent) -> None:
        """Stores a new event."""

    async def get(self, event_id: UUID) -> OutboxEvent | None:
        """Returns the event or None."""

    async def lock_ready(self, limit: int) -> list[OutboxEvent]:
        """Locks pending events whose next attempt is due, skipping rows locked elsewhere."""

    async def mark_published(self, event_id: UUID) -> None:
        """Records a broker-confirmed publication of a pending event."""

    async def schedule_publish_retry(self, event_id: UUID, delay: timedelta) -> None:
        """Counts a failed publication and postpones the next one."""

    async def mark_processed(self, event_id: UUID) -> None:
        """Records successful processing of the event."""

    async def register_failure(
        self, event_id: UUID, attempt: int, retry_delay: timedelta | None
    ) -> bool:
        """Counts a failed processing attempt once; None delay makes the event dead."""


class UnitOfWork(Protocol):
    """Transaction boundary giving access to repositories."""

    payments: PaymentRepository
    outbox: OutboxRepository

    async def __aenter__(self) -> Self:
        """Opens the transaction."""

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Closes the transaction, rolling back anything not committed."""

    async def commit(self) -> None:
        """Commits the transaction."""


UnitOfWorkFactory = Callable[[], UnitOfWork]


class EventPublisher(Protocol):
    """Publisher of payment events to the message broker."""

    async def publish(self, message: PaymentCreated) -> None:
        """Publishes the message; raises EventPublishError if the broker did not confirm it."""


class PaymentGateway(Protocol):
    """External payment gateway."""

    async def charge(self, payment: Payment) -> PaymentStatus:
        """Charges the payment; returns SUCCEEDED or FAILED."""


class WebhookSender(Protocol):
    """Client notifier of payment results."""

    async def send(self, payment: Payment) -> None:
        """Sends the result; raises WebhookDeliveryError unless the receiver confirmed it."""
