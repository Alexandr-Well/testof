"""Domain models of payments and outbox events."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any
from uuid import UUID


class Currency(StrEnum):
    """Currencies accepted for payment."""

    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    """Lifecycle status of a payment."""

    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class OutboxStatus(StrEnum):
    """Delivery status of an outbox event."""

    PENDING = "pending"
    PUBLISHED = "published"
    PROCESSED = "processed"
    DEAD = "dead"


@dataclass(frozen=True)
class PaymentDraft:
    """Client-supplied payment data before the payment is stored."""

    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    webhook_url: str


@dataclass
class Payment:
    """Stored payment."""

    id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    status: PaymentStatus
    idempotency_key: str
    request_hash: str
    created_at: datetime
    processed_at: datetime | None
    webhook_delivered_at: datetime | None


@dataclass
class OutboxEvent:
    """Event waiting for publication or processing, with its retry state."""

    id: UUID
    payment_id: UUID
    status: OutboxStatus
    next_attempt_at: datetime
    processing_attempts: int
    publish_attempts: int
    published_at: datetime | None
    created_at: datetime


@dataclass(frozen=True)
class PaymentCreated:
    """Message asking the consumer to process a payment."""

    event_id: UUID
    payment_id: UUID
    attempt: int
