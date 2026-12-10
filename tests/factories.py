from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

from payments.domain.models import Currency, OutboxEvent, OutboxStatus, Payment, PaymentStatus


def build_payment(
    idempotency_key: str | None = None, status: PaymentStatus = PaymentStatus.PENDING
) -> Payment:
    return Payment(
        id=uuid4(),
        amount=Decimal("100.00"),
        currency=Currency.RUB,
        description="Order 42",
        metadata={"order_id": 42},
        webhook_url="http://webhook-receiver:8080/ok",
        status=status,
        idempotency_key=idempotency_key or str(uuid4()),
        request_hash="0" * 64,
        created_at=datetime.now(tz=UTC),
        processed_at=None,
        webhook_delivered_at=None,
    )


def build_outbox_event(
    payment_id: UUID,
    status: OutboxStatus = OutboxStatus.PENDING,
    next_attempt_in: timedelta = timedelta(seconds=-1),
    processing_attempts: int = 0,
) -> OutboxEvent:
    created_at = datetime.now(tz=UTC)

    return OutboxEvent(
        id=uuid4(),
        payment_id=payment_id,
        status=status,
        next_attempt_at=created_at + next_attempt_in,
        processing_attempts=processing_attempts,
        publish_attempts=0,
        published_at=None,
        created_at=created_at,
    )
