"""SQLAlchemy table mappings."""

from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Index, Numeric, String, Text, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import DateTime

AMOUNT_PRECISION = 18
AMOUNT_SCALE = 2
IDEMPOTENCY_KEY_MAX_LENGTH = 255
REQUEST_HASH_LENGTH = 64
STATUS_MAX_LENGTH = 16
CURRENCY_LENGTH = 3


class Base(DeclarativeBase):
    """Declarative base of all tables."""

    type_annotation_map = {datetime: DateTime(timezone=True)}


class PaymentRecord(Base):
    """Row of the payments table."""

    __tablename__ = "payments"
    __table_args__ = (
        CheckConstraint("amount > 0", name="ck_payments_amount_positive"),
        CheckConstraint("currency IN ('RUB', 'USD', 'EUR')", name="ck_payments_currency"),
        CheckConstraint("status IN ('pending', 'succeeded', 'failed')", name="ck_payments_status"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(AMOUNT_PRECISION, AMOUNT_SCALE))
    currency: Mapped[str] = mapped_column(String(CURRENCY_LENGTH))
    description: Mapped[str] = mapped_column(Text)
    payment_metadata: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB)
    webhook_url: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(STATUS_MAX_LENGTH))
    idempotency_key: Mapped[str] = mapped_column(String(IDEMPOTENCY_KEY_MAX_LENGTH), unique=True)
    request_hash: Mapped[str] = mapped_column(String(REQUEST_HASH_LENGTH))
    created_at: Mapped[datetime] = mapped_column(server_default=text("now()"))
    processed_at: Mapped[datetime | None]
    webhook_delivered_at: Mapped[datetime | None]


class OutboxRecord(Base):
    """Row of the outbox table."""

    __tablename__ = "outbox"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'published', 'processed', 'dead')", name="ck_outbox_status"
        ),
        Index(
            "ix_outbox_ready",
            "next_attempt_at",
            postgresql_where=text("status = 'pending'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"), index=True)
    status: Mapped[str] = mapped_column(String(STATUS_MAX_LENGTH))
    next_attempt_at: Mapped[datetime]
    processing_attempts: Mapped[int] = mapped_column(server_default=text("0"))
    publish_attempts: Mapped[int] = mapped_column(server_default=text("0"))
    published_at: Mapped[datetime | None]
    created_at: Mapped[datetime] = mapped_column(server_default=text("now()"))
