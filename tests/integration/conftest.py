import asyncio
from collections.abc import AsyncIterator

import pytest
from aio_pika.abc import AbstractRobustQueue
from alembic import command
from alembic.config import Config
from faststream.rabbit import RabbitBroker
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from payments.adapters.broker.connection import create_broker
from payments.adapters.broker.topology import (
    DEAD_LETTER_QUEUE,
    PAYMENTS_NEW_QUEUE,
    declare_topology,
)
from payments.adapters.unit_of_work import SqlAlchemyUnitOfWork
from payments.domain.ports import UnitOfWorkFactory
from payments.settings import get_broker_settings, get_database_settings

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
def unit_of_work_factory(session_factory: async_sessionmaker) -> UnitOfWorkFactory:
    return lambda: SqlAlchemyUnitOfWork(session_factory=session_factory)


@pytest.fixture(scope="session")
async def broker() -> AsyncIterator[RabbitBroker]:
    rabbit_broker = create_broker(rabbitmq_url=get_broker_settings().rabbitmq_url)
    await rabbit_broker.start()
    await declare_topology(broker=rabbit_broker)

    yield rabbit_broker

    await rabbit_broker.stop()


@pytest.fixture
async def payments_queue(broker: RabbitBroker) -> AbstractRobustQueue:
    for queue in (PAYMENTS_NEW_QUEUE, DEAD_LETTER_QUEUE):
        declared_queue = await broker.declare_queue(queue)
        await declared_queue.purge()

    return await broker.declare_queue(PAYMENTS_NEW_QUEUE)


@pytest.fixture
async def dead_letter_queue(
    broker: RabbitBroker, payments_queue: AbstractRobustQueue
) -> AbstractRobustQueue:
    return await broker.declare_queue(DEAD_LETTER_QUEUE)
