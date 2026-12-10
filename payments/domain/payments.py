"""Use cases of creating and reading payments."""

import hashlib
import json
import logging
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

from payments.domain.errors import IdempotencyConflictError, PaymentNotFoundError
from payments.domain.models import OutboxEvent, OutboxStatus, Payment, PaymentDraft, PaymentStatus
from payments.domain.ports import UnitOfWorkFactory

AMOUNT_QUANTUM = Decimal("0.01")

logger = logging.getLogger(__name__)


class PaymentService:
    """Creates payments idempotently and reads them."""

    def __init__(self, unit_of_work_factory: UnitOfWorkFactory) -> None:
        self._unit_of_work_factory = unit_of_work_factory

    async def create(self, draft: PaymentDraft, idempotency_key: str) -> Payment:
        """
        Creates a pending payment and its outbox event in one transaction.

        A repeated request with the same key and body returns the payment created first.

        Args:
            draft (PaymentDraft): Client payment data.
            idempotency_key (str): Client idempotency key.

        Returns:
            Payment: The new payment, or the one created earlier with the same key.

        Raises:
            IdempotencyConflictError: If the key was used with a different body.
        """
        request_hash = calculate_request_hash(draft=draft)
        created_at = datetime.now(tz=UTC)
        payment = Payment(
            id=uuid4(),
            amount=draft.amount,
            currency=draft.currency,
            description=draft.description,
            metadata=draft.metadata,
            webhook_url=draft.webhook_url,
            status=PaymentStatus.PENDING,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            created_at=created_at,
            processed_at=None,
            webhook_delivered_at=None,
        )

        async with self._unit_of_work_factory() as unit_of_work:
            was_added = await unit_of_work.payments.add_if_absent(payment=payment)
            if was_added:
                await unit_of_work.outbox.add(
                    event=build_payment_created_event(payment_id=payment.id, created_at=created_at)
                )
                await unit_of_work.commit()
                logger.info("Payment created", extra={"payment_id": str(payment.id)})

                return payment

            existing_payment = await unit_of_work.payments.get_by_idempotency_key(
                idempotency_key=idempotency_key
            )

        if existing_payment.request_hash != request_hash:
            raise IdempotencyConflictError(
                f"Idempotency key {idempotency_key} was used with a different request"
            )

        return existing_payment

    async def get(self, payment_id: UUID) -> Payment:
        """
        Returns the payment by id.

        Args:
            payment_id (UUID): Payment id.

        Returns:
            Payment: The payment.

        Raises:
            PaymentNotFoundError: If the payment does not exist.
        """
        async with self._unit_of_work_factory() as unit_of_work:
            payment = await unit_of_work.payments.get(payment_id=payment_id)

        if not payment:
            raise PaymentNotFoundError(f"Payment {payment_id} not found")

        return payment


def calculate_request_hash(draft: PaymentDraft) -> str:
    """
    Returns a stable hash of the request body for idempotency checks.

    Amounts that differ only in notation, such as 100 and 100.00, give the same hash.

    Args:
        draft (PaymentDraft): Client payment data.

    Returns:
        str: Hex SHA-256 of the canonical JSON of the request.
    """
    canonical_request = {
        "amount": str(draft.amount.quantize(AMOUNT_QUANTUM)),
        "currency": draft.currency.value,
        "description": draft.description,
        "metadata": draft.metadata,
        "webhook_url": draft.webhook_url,
    }
    canonical_json = json.dumps(
        canonical_request, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )

    return hashlib.sha256(canonical_json.encode()).hexdigest()


def build_payment_created_event(payment_id: UUID, created_at: datetime) -> OutboxEvent:
    """
    Builds the outbox event that asks the consumer to process a new payment.

    Args:
        payment_id (UUID): Payment id.
        created_at (datetime): Payment creation time; the event is due immediately.

    Returns:
        OutboxEvent: Pending event without attempts.
    """
    return OutboxEvent(
        id=uuid4(),
        payment_id=payment_id,
        status=OutboxStatus.PENDING,
        next_attempt_at=created_at,
        processing_attempts=0,
        publish_attempts=0,
        published_at=None,
        created_at=created_at,
    )
