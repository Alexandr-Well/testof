"""RabbitMQ exchanges and queues of the payments flow."""

from faststream.rabbit import ExchangeType, QueueType, RabbitBroker, RabbitExchange, RabbitQueue

PAYMENTS_NEW_ROUTING_KEY = "payments.new"
DEAD_LETTER_ROUTING_KEY = "payments.new.dlq"
QUEUE_DELIVERY_LIMIT = 20

PAYMENTS_EXCHANGE = RabbitExchange(name="payments", type=ExchangeType.DIRECT, durable=True)
DEAD_LETTER_EXCHANGE = RabbitExchange(name="payments.dlx", type=ExchangeType.DIRECT, durable=True)
PAYMENTS_NEW_QUEUE = RabbitQueue(
    name="payments.new",
    queue_type=QueueType.QUORUM,
    routing_key=PAYMENTS_NEW_ROUTING_KEY,
    arguments={
        "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE.name,
        "x-dead-letter-routing-key": DEAD_LETTER_ROUTING_KEY,
        "x-delivery-limit": QUEUE_DELIVERY_LIMIT,
    },
)
DEAD_LETTER_QUEUE = RabbitQueue(
    name="payments.new.dlq",
    queue_type=QueueType.QUORUM,
    routing_key=DEAD_LETTER_ROUTING_KEY,
)


async def declare_topology(broker: RabbitBroker) -> None:
    """
    Declares exchanges, queues and bindings; safe to call from every process.

    Args:
        broker (RabbitBroker): Started broker.
    """
    payments_exchange = await broker.declare_exchange(PAYMENTS_EXCHANGE)
    dead_letter_exchange = await broker.declare_exchange(DEAD_LETTER_EXCHANGE)
    payments_queue = await broker.declare_queue(PAYMENTS_NEW_QUEUE)
    dead_letter_queue = await broker.declare_queue(DEAD_LETTER_QUEUE)

    await payments_queue.bind(exchange=payments_exchange, routing_key=PAYMENTS_NEW_ROUTING_KEY)
    await dead_letter_queue.bind(exchange=dead_letter_exchange, routing_key=DEAD_LETTER_ROUTING_KEY)
