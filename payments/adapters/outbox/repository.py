"""PostgreSQL storage of outbox events."""

from datetime import timedelta
from uuid import UUID

from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payments.adapters.orm import OutboxRecord
from payments.domain.models import OutboxEvent, OutboxStatus

ACTIVE_STATUSES = (OutboxStatus.PENDING.value, OutboxStatus.PUBLISHED.value)


class SqlAlchemyOutboxRepository:
    """Outbox repository working inside the caller's session."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, event: OutboxEvent) -> None:
        """
        Stores a new event.

        Args:
            event (OutboxEvent): Event to store.
        """
        await self._session.execute(
            insert(OutboxRecord).values(
                id=event.id,
                payment_id=event.payment_id,
                status=event.status.value,
                next_attempt_at=event.next_attempt_at,
                processing_attempts=event.processing_attempts,
                publish_attempts=event.publish_attempts,
                published_at=event.published_at,
                created_at=event.created_at,
            )
        )

    async def get(self, event_id: UUID) -> OutboxEvent | None:
        """
        Returns the event by id.

        Args:
            event_id (UUID): Event id.

        Returns:
            OutboxEvent | None: The event, or None if it does not exist.
        """
        record = await self._session.get(OutboxRecord, event_id, populate_existing=True)

        return _to_outbox_event(record=record) if record else None

    async def lock_ready(self, limit: int) -> list[OutboxEvent]:
        """
        Locks pending events whose next attempt time has come.

        Rows locked by another transaction are skipped, so several relays never take
        the same event.

        Args:
            limit (int): Maximum number of events.

        Returns:
            list[OutboxEvent]: Locked events, oldest next attempt first.
        """
        records = await self._session.scalars(
            select(OutboxRecord)
            .where(
                OutboxRecord.status == OutboxStatus.PENDING.value,
                OutboxRecord.next_attempt_at <= func.now(),
            )
            .order_by(OutboxRecord.next_attempt_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )

        return [_to_outbox_event(record=record) for record in records]

    async def mark_published(self, event_id: UUID) -> None:
        """
        Records a broker-confirmed publication of a pending event.

        Args:
            event_id (UUID): Event id.
        """
        await self._session.execute(
            update(OutboxRecord)
            .where(OutboxRecord.id == event_id, OutboxRecord.status == OutboxStatus.PENDING.value)
            .values(status=OutboxStatus.PUBLISHED.value, published_at=func.now())
        )

    async def schedule_publish_retry(self, event_id: UUID, delay: timedelta) -> None:
        """
        Counts a failed publication and postpones the next one.

        Args:
            event_id (UUID): Event id.
            delay (timedelta): Delay from the current database time.
        """
        await self._session.execute(
            update(OutboxRecord)
            .where(OutboxRecord.id == event_id, OutboxRecord.status == OutboxStatus.PENDING.value)
            .values(
                publish_attempts=OutboxRecord.publish_attempts + 1,
                next_attempt_at=func.now() + delay,
            )
        )

    async def mark_processed(self, event_id: UUID) -> None:
        """
        Records successful processing of an active event.

        Args:
            event_id (UUID): Event id.
        """
        await self._session.execute(
            update(OutboxRecord)
            .where(OutboxRecord.id == event_id, OutboxRecord.status.in_(ACTIVE_STATUSES))
            .values(status=OutboxStatus.PROCESSED.value)
        )

    async def register_failure(
        self, event_id: UUID, attempt: int, retry_delay: timedelta | None
    ) -> bool:
        """
        Counts a failed processing attempt exactly once.

        The update applies only while the stored counter equals attempt - 1, so a duplicate
        message for the same attempt changes nothing.

        Args:
            event_id (UUID): Event id.
            attempt (int): Number of the failed attempt, starting from 1.
            retry_delay (timedelta | None): Delay before the next attempt; None marks the
                event dead.

        Returns:
            bool: True if the failure was counted, False if it was counted before.
        """
        is_final_failure = retry_delay is None
        new_values = (
            {"status": OutboxStatus.DEAD.value}
            if is_final_failure
            else {"status": OutboxStatus.PENDING.value, "next_attempt_at": func.now() + retry_delay}
        )
        result = await self._session.execute(
            update(OutboxRecord)
            .where(
                OutboxRecord.id == event_id,
                OutboxRecord.processing_attempts == attempt - 1,
                OutboxRecord.status.in_(ACTIVE_STATUSES),
            )
            .values(processing_attempts=attempt, **new_values)
        )

        return result.rowcount == 1


def _to_outbox_event(record: OutboxRecord) -> OutboxEvent:
    return OutboxEvent(
        id=record.id,
        payment_id=record.payment_id,
        status=OutboxStatus(record.status),
        next_attempt_at=record.next_attempt_at,
        processing_attempts=record.processing_attempts,
        publish_attempts=record.publish_attempts,
        published_at=record.published_at,
        created_at=record.created_at,
    )
