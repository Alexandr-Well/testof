import json
from datetime import UTC, datetime

import httpx
import pytest

from payments.adapters.webhook.client import HttpWebhookSender
from payments.domain.errors import WebhookDeliveryError
from payments.domain.models import PaymentStatus
from tests.factories import build_payment


def build_sender(handler) -> HttpWebhookSender:
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    return HttpWebhookSender(http_client=http_client, timeout_seconds=10.0)


def build_completed_payment():
    payment = build_payment(status=PaymentStatus.SUCCEEDED)
    payment.processed_at = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

    return payment


@pytest.mark.parametrize("status_code", [302, 404, 500])
async def test_webhook_failure_status_raises(status_code: int) -> None:
    sender = build_sender(
        handler=lambda _: httpx.Response(
            status_code=status_code, headers={"Location": "http://other/hook"}
        )
    )

    with pytest.raises(WebhookDeliveryError):
        await sender.send(payment=build_completed_payment())


@pytest.mark.parametrize("error_type", [httpx.ReadTimeout, httpx.ConnectError])
async def test_webhook_transport_error_raises(error_type: type[httpx.TransportError]) -> None:
    def raise_error(request: httpx.Request) -> httpx.Response:
        raise error_type("webhook unavailable", request=request)

    sender = build_sender(handler=raise_error)

    with pytest.raises(WebhookDeliveryError):
        await sender.send(payment=build_completed_payment())


async def test_webhook_success_status_does_not_raise() -> None:
    sender = build_sender(handler=lambda _: httpx.Response(status_code=204))

    await sender.send(payment=build_completed_payment())


async def test_webhook_payload_contains_payment_result() -> None:
    received_bodies = []

    def record(request: httpx.Request) -> httpx.Response:
        received_bodies.append(json.loads(request.content))
        return httpx.Response(status_code=200)

    payment = build_completed_payment()

    await build_sender(handler=record).send(payment=payment)

    assert received_bodies == [
        {
            "payment_id": str(payment.id),
            "status": "succeeded",
            "amount": "100.00",
            "currency": "RUB",
            "processed_at": "2026-12-10T12:00:00Z",
        }
    ]
