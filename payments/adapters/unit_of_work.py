"""SQLAlchemy implementation of the unit of work."""

from types import TracebackType
from typing import Self

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.adapters.outbox.repository import SqlAlchemyOutboxRepository
from payments.adapters.payments.repository import SqlAlchemyPaymentRepository


class SqlAlchemyUnitOfWork:
    """One database transaction with payment and outbox repositories."""

    payments: SqlAlchemyPaymentRepository
    outbox: SqlAlchemyOutboxRepository

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._session: AsyncSession | None = None

    async def __aenter__(self) -> Self:
        self._session = self._session_factory()
        self.payments = SqlAlchemyPaymentRepository(session=self._session)
        self.outbox = SqlAlchemyOutboxRepository(session=self._session)

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._session.close()

    async def commit(self) -> None:
        """Commits the transaction."""
        await self._session.commit()
