import asyncio
from collections.abc import AsyncIterator, Callable

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from payments.adapters.unit_of_work import SqlAlchemyUnitOfWork
from payments.settings import get_database_settings

ALEMBIC_CONFIG_PATH = "alembic.ini"


async def run_alembic(direction: str, revision: str) -> None:
    alembic_config = Config(file_=ALEMBIC_CONFIG_PATH)
    migrate = command.upgrade if direction == "upgrade" else command.downgrade
    await asyncio.to_thread(migrate, alembic_config, revision)


@pytest.fixture(scope="session")
async def engine() -> AsyncIterator[AsyncEngine]:
    await run_alembic(direction="upgrade", revision="head")
    database_engine = create_async_engine(
        url=get_database_settings().database_url, poolclass=NullPool
    )

    yield database_engine

    await database_engine.dispose()


@pytest.fixture
async def session_factory(engine: AsyncEngine) -> async_sessionmaker:
    async with engine.begin() as connection:
        await connection.execute(text("TRUNCATE TABLE outbox, payments"))

    return async_sessionmaker(bind=engine, expire_on_commit=False)


@pytest.fixture
def unit_of_work_factory(
    session_factory: async_sessionmaker,
) -> Callable[[], SqlAlchemyUnitOfWork]:
    return lambda: SqlAlchemyUnitOfWork(session_factory=session_factory)
