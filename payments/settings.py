"""Service settings read from environment variables."""

from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings

DATABASE_POOL_SIZE = 5
DATABASE_MAX_OVERFLOW = 15


class DatabaseSettings(BaseSettings):
    """PostgreSQL connection settings shared by every process."""

    database_url: str


@lru_cache
def get_database_settings() -> DatabaseSettings:
    """
    Returns cached database settings.

    Returns:
        DatabaseSettings: Settings read from the environment.
    """
    return DatabaseSettings()


class ApiSettings(BaseSettings):
    """HTTP API settings."""

    api_key: SecretStr


@lru_cache
def get_api_settings() -> ApiSettings:
    """
    Returns cached HTTP API settings.

    Returns:
        ApiSettings: Settings read from the environment.
    """
    return ApiSettings()
