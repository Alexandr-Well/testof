"""HTTP delivery of payment results to client webhooks."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

import httpx
from pydantic import BaseModel

from payments.domain.errors import WebhookDeliveryError
from payments.domain.models import Currency, Payment, PaymentStatus

JSON_HEADERS = {"Content-Type": "application/json"}


class WebhookPayload(BaseModel):
    """JSON body of the webhook notification."""

    payment_id: UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    processed_at: datetime | None


class HttpWebhookSender:
    """Posts payment results; only a 2xx answer counts as delivered."""

    def __init__(self, http_client: httpx.AsyncClient, timeout_seconds: float) -> None:
        self._http_client = http_client
        self._timeout_seconds = timeout_seconds

    async def send(self, payment: Payment) -> None:
        """
        Sends the payment result to the payment webhook URL without following redirects.

        Args:
            payment (Payment): Payment with a final status.

        Raises:
            WebhookDeliveryError: On a transport error, timeout or non-2xx answer.
        """
        payload = WebhookPayload(
            payment_id=payment.id,
            status=payment.status,
            amount=payment.amount,
            currency=payment.currency,
            processed_at=payment.processed_at,
        )

        try:
            response = await self._http_client.post(
                url=payment.webhook_url,
                content=payload.model_dump_json(),
                headers=JSON_HEADERS,
                timeout=self._timeout_seconds,
                follow_redirects=False,
            )
        except httpx.HTTPError as error:
            raise WebhookDeliveryError(f"Webhook for payment {payment.id} failed") from error

        if not response.is_success:
            raise WebhookDeliveryError(
                f"Webhook for payment {payment.id} answered {response.status_code}"
            )
