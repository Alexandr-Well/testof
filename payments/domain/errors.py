"""Domain errors."""


class PaymentNotFoundError(Exception):
    """Payment with the requested id does not exist."""


class IdempotencyConflictError(Exception):
    """Idempotency key was already used with a different request body."""


class WebhookDeliveryError(Exception):
    """Webhook receiver did not confirm the notification."""


class EventPublishError(Exception):
    """Message broker did not confirm the event publication."""
