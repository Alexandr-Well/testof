"""Request and response schemas of the payments API."""

from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_validator

from payments.domain.models import Currency, Payment, PaymentDraft, PaymentStatus

AMOUNT_MAX_DIGITS = 18
AMOUNT_DECIMAL_PLACES = 2
DESCRIPTION_MAX_LENGTH = 1000
NUL_CHARACTER = "\x00"


class CreatePaymentRequest(BaseModel):
    """Body of the payment creation request."""

    model_config = ConfigDict(extra="forbid")

    amount: Decimal = Field(
        gt=0, max_digits=AMOUNT_MAX_DIGITS, decimal_places=AMOUNT_DECIMAL_PLACES
    )
    currency: Currency
    description: str = Field(max_length=DESCRIPTION_MAX_LENGTH)
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: HttpUrl

    @field_validator("description", "metadata")
    @classmethod
    def reject_nul_characters(cls, value: str | dict[str, Any]) -> str | dict[str, Any]:
        """
        Rejects NUL characters, which PostgreSQL cannot store in text or JSONB.

        Args:
            value (str | dict[str, Any]): Description or metadata.

        Returns:
            str | dict[str, Any]: The unchanged value.

        Raises:
            ValueError: If the value contains a NUL character at any depth.
        """
        if has_nul_character(value=value):
            raise ValueError("NUL characters are not allowed")

        return value

    def to_draft(self) -> PaymentDraft:
        """
        Converts the request into domain payment data.

        Returns:
            PaymentDraft: Client payment data.
        """
        return PaymentDraft(
            amount=self.amount,
            currency=self.currency,
            description=self.description,
            metadata=self.metadata,
            webhook_url=str(self.webhook_url),
        )


class CreatePaymentResponse(BaseModel):
    """Response to the payment creation request."""

    payment_id: UUID
    status: PaymentStatus
    created_at: datetime

    @classmethod
    def from_payment(cls, payment: Payment) -> "CreatePaymentResponse":
        """
        Builds the response from a payment.

        Args:
            payment (Payment): Created payment.

        Returns:
            CreatePaymentResponse: Response body.
        """
        return cls(payment_id=payment.id, status=payment.status, created_at=payment.created_at)


class PaymentResponse(BaseModel):
    """Detailed payment information."""

    payment_id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None

    @classmethod
    def from_payment(cls, payment: Payment) -> "PaymentResponse":
        """
        Builds the response from a payment.

        Args:
            payment (Payment): Stored payment.

        Returns:
            PaymentResponse: Response body.
        """
        return cls(
            payment_id=payment.id,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata,
            status=payment.status,
            idempotency_key=payment.idempotency_key,
            webhook_url=payment.webhook_url,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )


def has_nul_character(value: Any) -> bool:
    """
    Checks strings, dictionary keys and nested collections for NUL characters.

    Args:
        value (Any): JSON-compatible value.

    Returns:
        bool: True if any string inside contains a NUL character.
    """
    if isinstance(value, str):
        return NUL_CHARACTER in value

    if isinstance(value, dict):
        return any(
            has_nul_character(value=key) or has_nul_character(value=item)
            for key, item in value.items()
        )

    if isinstance(value, list):
        return any(has_nul_character(value=item) for item in value)

    return False
