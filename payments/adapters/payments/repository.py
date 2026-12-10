"""PostgreSQL storage of payments."""

from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payments.adapters.orm import PaymentRecord
from payments.domain.models import Currency, Payment, PaymentStatus


class SqlAlchemyPaymentRepository:
    """Payment repository working inside the caller's session."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add_if_absent(self, payment: Payment) -> bool:
        """
        Stores the payment unless another one already uses its idempotency key.

        Args:
            payment (Payment): Payment to store.

        Returns:
            bool: True if the payment was stored, False if the key was taken.
        """
        statement = (
            insert(PaymentRecord)
            .values(
                id=payment.id,
                amount=payment.amount,
                currency=payment.currency.value,
                description=payment.description,
                payment_metadata=payment.metadata,
                webhook_url=payment.webhook_url,
                status=payment.status.value,
                idempotency_key=payment.idempotency_key,
                request_hash=payment.request_hash,
                created_at=payment.created_at,
            )
            .on_conflict_do_nothing(index_elements=[PaymentRecord.idempotency_key])
            .returning(PaymentRecord.id)
        )
        inserted_id = await self._session.scalar(statement)

        return inserted_id is not None

    async def get(self, payment_id: UUID) -> Payment | None:
        """
        Returns the payment by id.

        Args:
            payment_id (UUID): Payment id.

        Returns:
            Payment | None: The payment, or None if it does not exist.
        """
        record = await self._session.get(PaymentRecord, payment_id, populate_existing=True)

        return _to_payment(record=record) if record else None

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        """
        Returns the payment created with the idempotency key.

        Args:
            idempotency_key (str): Client idempotency key.

        Returns:
            Payment | None: The payment, or None if the key is unused.
        """
        record = await self._session.scalar(
            select(PaymentRecord).where(PaymentRecord.idempotency_key == idempotency_key)
        )

        return _to_payment(record=record) if record else None

    async def complete_if_pending(self, payment_id: UUID, status: PaymentStatus) -> bool:
        """
        Sets a final status and processing time if the payment is still pending.

        Args:
            payment_id (UUID): Payment id.
            status (PaymentStatus): Final status.

        Returns:
            bool: True if the status changed, False if the payment was already final.
        """
        result = await self._session.execute(
            update(PaymentRecord)
            .where(
                PaymentRecord.id == payment_id,
                PaymentRecord.status == PaymentStatus.PENDING.value,
            )
            .values(status=status.value, processed_at=func.now())
        )

        return result.rowcount == 1

    async def mark_webhook_delivered(self, payment_id: UUID) -> None:
        """
        Records the first successful webhook delivery time.

        Args:
            payment_id (UUID): Payment id.
        """
        await self._session.execute(
            update(PaymentRecord)
            .where(PaymentRecord.id == payment_id, PaymentRecord.webhook_delivered_at.is_(None))
            .values(webhook_delivered_at=func.now())
        )


def _to_payment(record: PaymentRecord) -> Payment:
    return Payment(
        id=record.id,
        amount=record.amount,
        currency=Currency(record.currency),
        description=record.description,
        metadata=record.payment_metadata,
        webhook_url=record.webhook_url,
        status=PaymentStatus(record.status),
        idempotency_key=record.idempotency_key,
        request_hash=record.request_hash,
        created_at=record.created_at,
        processed_at=record.processed_at,
        webhook_delivered_at=record.webhook_delivered_at,
    )
