"""SQLAlchemy engine and session factory setup."""

from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from payments.settings import DATABASE_MAX_OVERFLOW, DATABASE_POOL_SIZE


def create_engine(database_url: str) -> AsyncEngine:
    """
    Creates a pooled async engine.

    Args:
        database_url (str): SQLAlchemy URL with the asyncpg driver.

    Returns:
        AsyncEngine: Engine with the service connection pool settings.
    """
    return create_async_engine(
        url=database_url,
        pool_size=DATABASE_POOL_SIZE,
        max_overflow=DATABASE_MAX_OVERFLOW,
        pool_pre_ping=True,
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker:
    """
    Creates a session factory bound to the engine.

    Args:
        engine (AsyncEngine): Database engine.

    Returns:
        async_sessionmaker: Factory of sessions that keep objects usable after commit.
    """
    return async_sessionmaker(bind=engine, expire_on_commit=False)
