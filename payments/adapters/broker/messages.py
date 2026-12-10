"""Wire format of broker messages."""

from uuid import UUID

from pydantic import BaseModel, Field

from payments.domain.models import PaymentCreated


class PaymentCreatedMessage(BaseModel):
    """JSON body of a payments.new message."""

    event_id: UUID
    payment_id: UUID
    attempt: int = Field(ge=1)

    @classmethod
    def from_event(cls, event: PaymentCreated) -> "PaymentCreatedMessage":
        """
        Builds the message body from a domain event.

        Args:
            event (PaymentCreated): Domain event.

        Returns:
            PaymentCreatedMessage: Message body.
        """
        return cls(event_id=event.event_id, payment_id=event.payment_id, attempt=event.attempt)

    def to_event(self) -> PaymentCreated:
        """
        Converts the message body into a domain event.

        Returns:
            PaymentCreated: Domain event.
        """
        return PaymentCreated(
            event_id=self.event_id, payment_id=self.payment_id, attempt=self.attempt
        )
