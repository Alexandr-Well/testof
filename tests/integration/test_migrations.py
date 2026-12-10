from collections.abc import AsyncIterator

import pytest
from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.integration.conftest import run_alembic

APPLICATION_TABLES = {"payments", "outbox"}


async def get_table_names(engine: AsyncEngine) -> set[str]:
    async with engine.connect() as connection:
        table_names = await connection.run_sync(
            lambda sync_connection: inspect(sync_connection).get_table_names()
        )

    return set(table_names)


@pytest.fixture
async def downgraded_engine(engine: AsyncEngine) -> AsyncIterator[AsyncEngine]:
    await run_alembic(direction="downgrade", revision="base")

    yield engine

    await run_alembic(direction="upgrade", revision="head")


async def test_downgrade_to_base_drops_application_tables(downgraded_engine: AsyncEngine) -> None:
    table_names = await get_table_names(engine=downgraded_engine)

    assert not table_names & APPLICATION_TABLES


async def test_upgrade_from_base_creates_application_tables(
    downgraded_engine: AsyncEngine,
) -> None:
    await run_alembic(direction="upgrade", revision="head")

    table_names = await get_table_names(engine=downgraded_engine)

    assert APPLICATION_TABLES <= table_names
