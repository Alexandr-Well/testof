import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from payments.adapters.orm import OutboxRecord, PaymentRecord
from payments.adapters.unit_of_work import SqlAlchemyUnitOfWork
from payments.api.dependencies import get_payment_service
from payments.app import create_app
from payments.domain.payments import PaymentService

API_KEY = "test-api-key"
PAYMENTS_URL = "/api/v1/payments"
VALID_BODY: dict[str, Any] = {
    "amount": "100.00",
    "currency": "RUB",
    "description": "Order 42",
    "metadata": {"order_id": 42},
    "webhook_url": "http://webhook-receiver:8080/ok",
}


def build_headers(idempotency_key: str | None = None) -> dict[str, str]:
    return {"X-API-Key": API_KEY, "Idempotency-Key": idempotency_key or str(uuid4())}


@pytest.fixture
async def client(session_factory: async_sessionmaker) -> AsyncIterator[httpx.AsyncClient]:
    application = create_app()
    application.dependency_overrides[get_payment_service] = lambda: PaymentService(
        unit_of_work_factory=lambda: SqlAlchemyUnitOfWork(session_factory=session_factory)
    )
    transport = httpx.ASGITransport(app=application)

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http_client:
        yield http_client


async def count_rows(session_factory: async_sessionmaker, record_type: type) -> int:
    async with session_factory() as session:
        return await session.scalar(select(func.count()).select_from(record_type))


async def test_create_returns_202_with_pending_payment(client: httpx.AsyncClient) -> None:
    response = await client.post(PAYMENTS_URL, json=VALID_BODY, headers=build_headers())

    assert (response.status_code, response.json()["status"]) == (202, "pending")


async def test_create_response_contains_payment_id_and_created_at(
    client: httpx.AsyncClient,
) -> None:
    response = await client.post(PAYMENTS_URL, json=VALID_BODY, headers=build_headers())

    assert {"payment_id", "status", "created_at"} == set(response.json())


async def test_create_adds_one_outbox_event(
    client: httpx.AsyncClient, session_factory: async_sessionmaker
) -> None:
    await client.post(PAYMENTS_URL, json=VALID_BODY, headers=build_headers())

    assert await count_rows(session_factory=session_factory, record_type=OutboxRecord) == 1


async def test_repeated_key_returns_same_payment_id(client: httpx.AsyncClient) -> None:
    headers = build_headers()
    first_response = await client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers)

    second_response = await client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers)

    assert second_response.json()["payment_id"] == first_response.json()["payment_id"]


async def test_repeated_key_adds_no_second_event(
    client: httpx.AsyncClient, session_factory: async_sessionmaker
) -> None:
    headers = build_headers()
    await client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers)

    await client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers)

    assert await count_rows(session_factory=session_factory, record_type=OutboxRecord) == 1


async def test_ten_parallel_requests_with_one_key_create_one_payment(
    client: httpx.AsyncClient, session_factory: async_sessionmaker
) -> None:
    headers = build_headers()

    await asyncio.gather(
        *(client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers) for _ in range(10))
    )

    assert await count_rows(session_factory=session_factory, record_type=PaymentRecord) == 1


async def test_same_key_with_different_body_returns_409(client: httpx.AsyncClient) -> None:
    headers = build_headers()
    await client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers)

    response = await client.post(
        PAYMENTS_URL, json={**VALID_BODY, "amount": "200.00"}, headers=headers
    )

    assert response.status_code == 409


async def test_equal_amount_formats_are_same_request(client: httpx.AsyncClient) -> None:
    headers = build_headers()

    responses = [
        await client.post(PAYMENTS_URL, json={**VALID_BODY, "amount": amount}, headers=headers)
        for amount in (100, 100.0, "100.00")
    ]

    assert [response.status_code for response in responses] == [202, 202, 202]


@pytest.mark.parametrize("method", ["POST", "GET"])
@pytest.mark.parametrize("api_key", [None, "wrong-key", "ключ".encode()])
async def test_invalid_api_key_returns_401(
    client: httpx.AsyncClient, method: str, api_key: str | bytes | None
) -> None:
    headers = {"Idempotency-Key": str(uuid4())}
    if api_key is not None:
        headers["X-API-Key"] = api_key
    url = PAYMENTS_URL if method == "POST" else f"{PAYMENTS_URL}/{uuid4()}"

    response = await client.request(
        method, url, json=VALID_BODY if method == "POST" else None, headers=headers
    )

    assert response.status_code == 401


@pytest.mark.parametrize("idempotency_key", [None, "", "k" * 256])
async def test_invalid_idempotency_key_returns_422(
    client: httpx.AsyncClient, idempotency_key: str | None
) -> None:
    headers = {"X-API-Key": API_KEY}
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key

    response = await client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers)

    assert response.status_code == 422


@pytest.mark.parametrize(
    "body_change",
    [
        {"amount": 0},
        {"amount": -1},
        {"amount": "1.001"},
        {"amount": "NaN"},
        {"amount": "1e20"},
        {"currency": "GBP"},
        {"webhook_url": "ftp://example.com/hook"},
        {"description": "bad\u0000text"},
        {"metadata": {"bad\u0000key": 1}},
        {"metadata": {"nested": {"items": ["bad\u0000value"]}}},
    ],
)
async def test_invalid_body_returns_422(
    client: httpx.AsyncClient, body_change: dict[str, Any]
) -> None:
    response = await client.post(
        PAYMENTS_URL, json={**VALID_BODY, **body_change}, headers=build_headers()
    )

    assert response.status_code == 422


async def test_get_returns_payment_details(client: httpx.AsyncClient) -> None:
    headers = build_headers()
    created = (await client.post(PAYMENTS_URL, json=VALID_BODY, headers=headers)).json()

    response = await client.get(f"{PAYMENTS_URL}/{created['payment_id']}", headers=headers)

    assert response.json() == {
        "payment_id": created["payment_id"],
        "amount": "100.00",
        "currency": "RUB",
        "description": "Order 42",
        "metadata": {"order_id": 42},
        "status": "pending",
        "idempotency_key": headers["Idempotency-Key"],
        "webhook_url": "http://webhook-receiver:8080/ok",
        "created_at": created["created_at"],
        "processed_at": None,
    }


async def test_get_unknown_payment_returns_404(client: httpx.AsyncClient) -> None:
    response = await client.get(f"{PAYMENTS_URL}/{uuid4()}", headers=build_headers())

    assert response.status_code == 404
