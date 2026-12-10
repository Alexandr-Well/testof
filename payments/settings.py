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


class BrokerSettings(BaseSettings):
    """RabbitMQ connection settings."""

    rabbitmq_url: str


@lru_cache
def get_broker_settings() -> BrokerSettings:
    """
    Returns cached RabbitMQ settings.

    Returns:
        BrokerSettings: Settings read from the environment.
    """
    return BrokerSettings()


class RelaySettings(BaseSettings):
    """Outbox relay loop settings."""

    relay_poll_interval_seconds: float = 1.0
    relay_batch_size: int = 100


@lru_cache
def get_relay_settings() -> RelaySettings:
    """
    Returns cached outbox relay settings.

    Returns:
        RelaySettings: Settings read from the environment.
    """
    return RelaySettings()


class WorkerSettings(BaseSettings):
    """Consumer settings: gateway emulation, webhook delivery and redelivery pause."""

    gateway_min_delay_seconds: float = 2.0
    gateway_max_delay_seconds: float = 5.0
    gateway_success_rate: float = 0.9
    webhook_timeout_seconds: float = 10.0
    redelivery_pause_seconds: float = 5.0


@lru_cache
def get_worker_settings() -> WorkerSettings:
    """
    Returns cached consumer process settings.

    Returns:
        WorkerSettings: Settings read from the environment.
    """
    return WorkerSettings()
