"""Payments API routes."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, status

from payments.adapters.orm import IDEMPOTENCY_KEY_MAX_LENGTH
from payments.api.dependencies import get_payment_service, verify_api_key
from payments.api.schemas import CreatePaymentRequest, CreatePaymentResponse, PaymentResponse
from payments.domain.payments import PaymentService

router = APIRouter(
    prefix="/api/v1/payments", tags=["payments"], dependencies=[Depends(verify_api_key)]
)


@router.post("", status_code=status.HTTP_202_ACCEPTED, response_model=CreatePaymentResponse)
async def create_payment(
    payment_request: CreatePaymentRequest,
    payment_service: Annotated[PaymentService, Depends(get_payment_service)],
    idempotency_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=IDEMPOTENCY_KEY_MAX_LENGTH)
    ],
) -> CreatePaymentResponse:
    """
    Accepts a payment for asynchronous processing.

    Args:
        payment_request (CreatePaymentRequest): Payment data.
        payment_service (PaymentService): Payment use cases.
        idempotency_key (str): Client key protecting from duplicate payments.

    Returns:
        CreatePaymentResponse: Payment id, status and creation time.
    """
    payment = await payment_service.create(
        draft=payment_request.to_draft(), idempotency_key=idempotency_key
    )

    return CreatePaymentResponse.from_payment(payment=payment)


@router.get("/{payment_id}", response_model=PaymentResponse)
async def get_payment(
    payment_id: UUID,
    payment_service: Annotated[PaymentService, Depends(get_payment_service)],
) -> PaymentResponse:
    """
    Returns detailed payment information.

    Args:
        payment_id (UUID): Payment id.
        payment_service (PaymentService): Payment use cases.

    Returns:
        PaymentResponse: Payment details.
    """
    payment = await payment_service.get(payment_id=payment_id)

    return PaymentResponse.from_payment(payment=payment)
