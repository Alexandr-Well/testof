"""RabbitMQ broker factory."""

from faststream.rabbit import Channel, RabbitBroker

CONSUMER_PREFETCH_COUNT = 10
GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS = 30.0


def create_broker(
    rabbitmq_url: str, graceful_timeout_seconds: float = GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS
) -> RabbitBroker:
    """
    Creates a broker whose publications are confirmed and fail when unroutable.

    Args:
        rabbitmq_url (str): AMQP connection URL.
        graceful_timeout_seconds (float): Time given to running handlers on shutdown.

    Returns:
        RabbitBroker: Not yet started broker.
    """
    return RabbitBroker(
        url=rabbitmq_url,
        default_channel=Channel(
            prefetch_count=CONSUMER_PREFETCH_COUNT,
            publisher_confirms=True,
            on_return_raises=True,
        ),
        graceful_timeout=graceful_timeout_seconds,
    )
